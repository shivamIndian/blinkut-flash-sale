import { randomUUID } from 'node:crypto';
import { Kafka, logLevel, type Admin, type Producer, type Consumer } from 'kafkajs';
import type { Pool } from 'pg';
import { z } from 'zod';
import {
  HTTP_HEADERS,
  KAFKA_TOPICS,
  type EventEnvelope,
  type HealthCheckDetail,
} from '@blinkut/contracts';
import { Counter, Gauge, type Logger, type Registry } from '@blinkut/observability';
import { getOutboxLagStats, publishNextOutboxBatch } from '@blinkut/outbox';

export type { Kafka, Producer, Consumer } from 'kafkajs';
export { MessagingRuntime } from './runtime';

export interface TopicSpec {
  topic: string;
  numPartitions: number;
  replicationFactor: number;
  partitionKey: string;
}

export const TOPIC_SPECS: TopicSpec[] = [
  {
    topic: KAFKA_TOPICS.INVENTORY_EVENTS,
    numPartitions: 6,
    replicationFactor: 1,
    partitionKey: '{store_id}:{product_id}',
  },
  {
    topic: KAFKA_TOPICS.INVENTORY_EVENTS_DLQ,
    numPartitions: 3,
    replicationFactor: 1,
    partitionKey: 'original_key',
  },
  {
    topic: KAFKA_TOPICS.ORDER_EVENTS,
    numPartitions: 6,
    replicationFactor: 1,
    partitionKey: '{order_id}',
  },
  {
    topic: KAFKA_TOPICS.ORDER_EVENTS_DLQ,
    numPartitions: 3,
    replicationFactor: 1,
    partitionKey: 'original_key',
  },
  {
    topic: KAFKA_TOPICS.PAYMENT_EVENTS,
    numPartitions: 6,
    replicationFactor: 1,
    partitionKey: '{order_id}',
  },
  {
    topic: KAFKA_TOPICS.PAYMENT_EVENTS_DLQ,
    numPartitions: 3,
    replicationFactor: 1,
    partitionKey: 'original_key',
  },
  {
    topic: KAFKA_TOPICS.NOTIFICATION_EVENTS,
    numPartitions: 3,
    replicationFactor: 1,
    partitionKey: '{order_id}',
  },
];

export const DLQ_TOPIC_BY_SOURCE: Record<string, string> = {
  [KAFKA_TOPICS.INVENTORY_EVENTS]: KAFKA_TOPICS.INVENTORY_EVENTS_DLQ,
  [KAFKA_TOPICS.ORDER_EVENTS]: KAFKA_TOPICS.ORDER_EVENTS_DLQ,
  [KAFKA_TOPICS.PAYMENT_EVENTS]: KAFKA_TOPICS.PAYMENT_EVENTS_DLQ,
};

export const EventEnvelopeSchema = z.object({
  event_id: z.string().uuid(),
  event_type: z.string().min(3),
  event_version: z.number().int().min(1),
  aggregate_type: z.enum(['inventory_item', 'order', 'payment', 'notification']),
  aggregate_id: z.string().min(1),
  aggregate_version: z.number().int().min(1),
  occurred_at: z.string().min(1),
  correlation_id: z.string().min(1).max(128),
  trace_id: z.string().nullable().optional().default(null),
  producer: z.string().min(1),
  payload: z.record(z.unknown()),
});

export function validateEventEnvelope(raw: unknown): EventEnvelope {
  const parsed = EventEnvelopeSchema.safeParse(raw);
  if (!parsed.success) {
    throw new Error(
      `Invalid event envelope: ${parsed.error.issues.map((i) => `${i.path.join('.')}: ${i.message}`).join('; ')}`,
    );
  }
  return {
    ...parsed.data,
    trace_id: parsed.data.trace_id ?? null,
  };
}

/**
 * Thrown when a consumer receives an event whose aggregate_version skips ahead of the expected
 * next version (current + 1), signaling a potential missing/out-of-order event.
 */
export class SequenceGapError extends Error {
  public readonly code = 'SEQUENCE_GAP';
  constructor(
    public readonly aggregateId: string,
    public readonly expectedVersion: number,
    public readonly receivedVersion: number,
  ) {
    super(
      `Sequence gap for ${aggregateId}: expected version ${expectedVersion}, received ${receivedVersion}`,
    );
    this.name = 'SequenceGapError';
  }
}

export interface DlqEnvelope {
  dlq_id: string;
  original_topic: string;
  original_partition: number;
  original_offset: string;
  original_key: string | null;
  original_event_id: string | null;
  consumer_group: string;
  error_code: string | null;
  error_message: string;
  attempts: number;
  correlation_id: string | null;
  failed_at: string;
  raw_message: string;
}

export function createKafkaClient(clientId: string, brokers: string[]): Kafka {
  return new Kafka({
    clientId,
    brokers,
    logLevel: logLevel.WARN,
    connectionTimeout: 5_000,
    requestTimeout: 10_000,
    retry: {
      initialRetryTime: 250,
      retries: 5,
    },
  });
}

export async function createIdempotentProducer(kafka: Kafka): Promise<Producer> {
  const producer = kafka.producer({
    idempotent: true,
    maxInFlightRequests: 1,
    allowAutoTopicCreation: false,
  });
  await producer.connect();
  return producer;
}

export async function checkKafkaHealth(kafka: Kafka): Promise<HealthCheckDetail> {
  const start = Date.now();
  const admin: Admin = kafka.admin();
  try {
    await admin.connect();
    await admin.fetchTopicMetadata({ topics: [] });
    return { status: 'ok', latency_ms: Date.now() - start };
  } catch (err) {
    return {
      status: 'error',
      latency_ms: Date.now() - start,
      message: err instanceof Error ? err.message : 'Kafka broker health check failed',
    };
  } finally {
    try {
      await admin.disconnect();
    } catch {
      // Ignore disconnect error on failed probe
    }
  }
}

export async function ensureTopics(kafka: Kafka, topics: TopicSpec[] = TOPIC_SPECS): Promise<void> {
  const admin = kafka.admin();
  await admin.connect();
  try {
    await admin.createTopics({
      waitForLeaders: true,
      topics: topics.map((t) => ({
        topic: t.topic,
        numPartitions: t.numPartitions,
        replicationFactor: t.replicationFactor,
      })),
    });
  } finally {
    await admin.disconnect();
  }
}

export class MessagingMetrics {
  public readonly outboxLagCount: Gauge;
  public readonly outboxOldestAgeSeconds: Gauge;
  public readonly outboxPublishedTotal: Counter;
  public readonly outboxFailedTotal: Counter;
  public readonly consumerMessagesTotal: Counter;
  public readonly consumerRetriesTotal: Counter;
  public readonly dlqMessagesTotal: Counter;
  public readonly consumerLag: Gauge;

  constructor(registry: Registry) {
    this.outboxLagCount = new Gauge({
      name: 'outbox_lag_count',
      help: 'Number of unpublished events waiting in service outbox_events',
      registers: [registry],
    });
    this.outboxOldestAgeSeconds = new Gauge({
      name: 'outbox_oldest_age_seconds',
      help: 'Age in seconds of the oldest unpublished outbox event',
      registers: [registry],
    });
    this.outboxPublishedTotal = new Counter({
      name: 'outbox_published_total',
      help: 'Total outbox events published to broker',
      labelNames: ['topic'],
      registers: [registry],
    });
    this.outboxFailedTotal = new Counter({
      name: 'outbox_failed_total',
      help: 'Total outbox publish attempts that failed',
      registers: [registry],
    });
    this.consumerMessagesTotal = new Counter({
      name: 'consumer_messages_total',
      help: 'Total messages handled by consumer',
      labelNames: ['topic', 'consumer_group', 'outcome'],
      registers: [registry],
    });
    this.consumerRetriesTotal = new Counter({
      name: 'consumer_retries_total',
      help: 'Total consumer retry attempts',
      labelNames: ['topic', 'consumer_group'],
      registers: [registry],
    });
    this.dlqMessagesTotal = new Counter({
      name: 'dlq_messages_total',
      help: 'Total messages routed to dead-letter queues',
      labelNames: ['topic', 'consumer_group'],
      registers: [registry],
    });
    this.consumerLag = new Gauge({
      name: 'consumer_lag',
      help: 'Approximate offset lag for consumer group partitions',
      labelNames: ['topic', 'consumer_group', 'partition'],
      registers: [registry],
    });
  }
}

export interface PublishMessageInput {
  topic: string;
  key: string;
  value: string;
  headers?: Record<string, string>;
}

export type SendMessageFn = (msg: PublishMessageInput) => Promise<void>;

/**
 * Reusable background Outbox publisher worker.
 * Maintains strict per-aggregate ordering via @blinkut/outbox advisory locks
 * and publishes with acks=all (-1) + correlation headers.
 */
export class OutboxPublisherWorker {
  private timer: NodeJS.Timeout | undefined;
  private running = false;

  constructor(
    private readonly pool: Pool,
    private readonly sendFn: SendMessageFn,
    private readonly metrics: MessagingMetrics,
    private readonly logger: Logger,
    private readonly intervalMs = 250,
    private readonly batchSize = 50,
  ) {}

  start(): void {
    if (this.timer) return;
    this.timer = setInterval(() => {
      void this.tick();
    }, this.intervalMs);
    this.timer.unref?.();
  }

  stop(): void {
    if (this.timer) {
      clearInterval(this.timer);
      this.timer = undefined;
    }
  }

  async tick(): Promise<{ published: number; failed: number }> {
    if (this.running) return { published: 0, failed: 0 };
    this.running = true;
    try {
      const res = await publishNextOutboxBatch(
        this.pool,
        async (row, envelope) => {
          const headers: Record<string, string> = {
            [HTTP_HEADERS.CORRELATION_ID]: envelope.correlation_id,
            'x-event-id': envelope.event_id,
            'x-event-type': envelope.event_type,
            'x-aggregate-version': String(envelope.aggregate_version),
          };
          if (envelope.trace_id) {
            headers[HTTP_HEADERS.TRACEPARENT] = `00-${envelope.trace_id}-0000000000000001-01`;
          }
          await this.sendFn({
            topic: row.topic,
            key: row.partition_key,
            value: JSON.stringify(envelope),
            headers,
          });
          this.metrics.outboxPublishedTotal.inc({ topic: row.topic });
        },
        this.batchSize,
      );
      if (res.failed > 0) this.metrics.outboxFailedTotal.inc(res.failed);
      const lag = await getOutboxLagStats(this.pool);
      this.metrics.outboxLagCount.set(lag.pendingCount);
      this.metrics.outboxOldestAgeSeconds.set(lag.oldestAgeSeconds);
      return res;
    } catch (err) {
      this.logger.warn({ err }, 'outbox_publisher_tick_failed');
      return { published: 0, failed: 1 };
    } finally {
      this.running = false;
    }
  }
}

export interface ConsumedRecordMeta {
  topic: string;
  partition: number;
  offset: string;
  key: string | null;
}

export interface RetryPolicy {
  maxAttempts: number;
  baseDelayMs: number;
}

export interface ProcessWithRetryResult {
  outcome: 'processed' | 'dlq';
  attempts: number;
  dlqEnvelope?: DlqEnvelope;
}

/**
 * Executes a consumer message handler with envelope validation, bounded exponential backoff retries,
 * and Dead-Letter Queue publication on exhaustion.
 * Offset commit happens ONLY in the caller after this function resolves cleanly.
 */
export async function processMessageWithRetryAndDlq(options: {
  rawValue: string;
  meta: ConsumedRecordMeta;
  consumerGroup: string;
  handler: (envelope: EventEnvelope, meta: ConsumedRecordMeta) => Promise<void>;
  sendToDlq: (dlqTopic: string, envelope: DlqEnvelope) => Promise<void>;
  metrics?: MessagingMetrics;
  logger?: Logger;
  retryPolicy?: RetryPolicy;
}): Promise<ProcessWithRetryResult> {
  const maxAttempts = options.retryPolicy?.maxAttempts ?? 3;
  const baseDelayMs = options.retryPolicy?.baseDelayMs ?? 150;
  let lastError: unknown;
  let parsedEventId: string | null = null;
  let parsedCorrId: string | null = null;

  for (let attempt = 1; attempt <= maxAttempts; attempt++) {
    try {
      const json = JSON.parse(options.rawValue) as Record<string, unknown>;
      if (typeof json.event_id === 'string') parsedEventId = json.event_id;
      if (typeof json.correlation_id === 'string') parsedCorrId = json.correlation_id;
      const envelope = validateEventEnvelope(json);
      await options.handler(envelope, options.meta);
      options.metrics?.consumerMessagesTotal.inc({
        topic: options.meta.topic,
        consumer_group: options.consumerGroup,
        outcome: 'processed',
      });
      return { outcome: 'processed', attempts: attempt };
    } catch (err) {
      lastError = err;
      if (attempt < maxAttempts) {
        options.metrics?.consumerRetriesTotal.inc({
          topic: options.meta.topic,
          consumer_group: options.consumerGroup,
        });
        const delayMs = baseDelayMs * Math.pow(3, attempt - 1);
        await new Promise((r) => setTimeout(r, delayMs));
      }
    }
  }

  const errCode =
    lastError &&
    typeof lastError === 'object' &&
    'code' in lastError &&
    typeof lastError.code === 'string'
      ? lastError.code
      : lastError instanceof SyntaxError
        ? 'INVALID_JSON'
        : 'HANDLER_ERROR';
  const errMsg = lastError instanceof Error ? lastError.message : String(lastError);

  const dlqTopic = DLQ_TOPIC_BY_SOURCE[options.meta.topic] ?? `${options.meta.topic}.dlq`;
  const dlqEnvelope: DlqEnvelope = {
    dlq_id: randomUUID(),
    original_topic: options.meta.topic,
    original_partition: options.meta.partition,
    original_offset: options.meta.offset,
    original_key: options.meta.key,
    original_event_id: parsedEventId,
    consumer_group: options.consumerGroup,
    error_code: errCode,
    error_message: errMsg.slice(0, 1000),
    attempts: maxAttempts,
    correlation_id: parsedCorrId,
    failed_at: new Date().toISOString(),
    raw_message: options.rawValue,
  };

  await options.sendToDlq(dlqTopic, dlqEnvelope);
  options.metrics?.dlqMessagesTotal.inc({
    topic: options.meta.topic,
    consumer_group: options.consumerGroup,
  });
  options.metrics?.consumerMessagesTotal.inc({
    topic: options.meta.topic,
    consumer_group: options.consumerGroup,
    outcome: 'dlq',
  });
  options.logger?.error(
    {
      dlq_topic: dlqTopic,
      original_topic: options.meta.topic,
      original_offset: options.meta.offset,
      error_code: errCode,
      event_id: parsedEventId,
    },
    'message_routed_to_dlq',
  );
  return { outcome: 'dlq', attempts: maxAttempts, dlqEnvelope };
}

/**
 * Starts a KafkaJS consumer with autoCommit disabled — offsets commit STRICTLY after
 * DB transaction commit (or DLQ handoff).
 */
export async function startKafkaInboxConsumer(options: {
  kafka: Kafka;
  producer: Producer;
  groupId: string;
  topics: string[];
  handler: (envelope: EventEnvelope, meta: ConsumedRecordMeta) => Promise<void>;
  metrics?: MessagingMetrics;
  logger: Logger;
  fromBeginning?: boolean;
  retryPolicy?: RetryPolicy;
}): Promise<Consumer> {
  const consumer = options.kafka.consumer({ groupId: options.groupId });
  await consumer.connect();
  await consumer.subscribe({
    topics: options.topics,
    fromBeginning: options.fromBeginning ?? false,
  });
  await consumer.run({
    autoCommit: false,
    eachMessage: async ({ topic, partition, message }) => {
      const rawValue = message.value?.toString('utf8') ?? '';
      await processMessageWithRetryAndDlq({
        rawValue,
        meta: {
          topic,
          partition,
          offset: message.offset,
          key: message.key?.toString('utf8') ?? null,
        },
        consumerGroup: options.groupId,
        handler: options.handler,
        sendToDlq: async (dlqTopic, dlqEnvelope) => {
          await options.producer.send({
            topic: dlqTopic,
            acks: -1,
            messages: [
              {
                key: dlqEnvelope.original_key ?? dlqEnvelope.dlq_id,
                value: JSON.stringify(dlqEnvelope),
              },
            ],
          });
        },
        metrics: options.metrics,
        logger: options.logger,
        retryPolicy: options.retryPolicy,
      });

      const nextOffset = (BigInt(message.offset) + 1n).toString();
      await consumer.commitOffsets([{ topic, partition, offset: nextOffset }]);
    },
  });
  return consumer;
}
