import type { Pool } from 'pg';
import type { Logger } from '@blinkut/observability';
import {
  type MessagingMetrics,
  OutboxPublisherWorker,
  createIdempotentProducer,
  startKafkaInboxConsumer,
  type ConsumedRecordMeta,
  type Consumer,
  type Kafka,
  type Producer,
} from './index';
import type { EventEnvelope } from '@blinkut/contracts';

/**
 * Reusable NestJS lifecycle wrapper (duck-types OnModuleInit / OnModuleDestroy).
 * Connects lazily without blocking HTTP readiness if the broker is temporarily restarting.
 */
export class MessagingRuntime {
  private producer: Producer | undefined;
  private outboxWorker: OutboxPublisherWorker | undefined;
  private consumers: Consumer[] = [];
  private stopped = false;

  constructor(
    private readonly options: {
      kafka: Kafka;
      pool?: Pool;
      metrics: MessagingMetrics;
      logger: Logger;
      consumers?: Array<{
        groupId: string;
        topics: string[];
        handler: (envelope: EventEnvelope, meta: ConsumedRecordMeta) => Promise<void>;
      }>;
    },
  ) {}

  onModuleInit(): void {
    void this.startWithRetry();
  }

  private async startWithRetry(): Promise<void> {
    if (this.stopped) return;
    try {
      const producer = await createIdempotentProducer(this.options.kafka);
      this.producer = producer;

      if (this.options.pool) {
        this.outboxWorker = new OutboxPublisherWorker(
          this.options.pool,
          async (msg) => {
            await producer.send({
              topic: msg.topic,
              acks: -1,
              messages: [{ key: msg.key, value: msg.value, headers: msg.headers }],
            });
          },
          this.options.metrics,
          this.options.logger,
        );
        this.outboxWorker.start();
      }

      for (const spec of this.options.consumers ?? []) {
        const consumer = await startKafkaInboxConsumer({
          kafka: this.options.kafka,
          producer,
          groupId: spec.groupId,
          topics: spec.topics,
          handler: spec.handler,
          metrics: this.options.metrics,
          logger: this.options.logger,
        });
        this.consumers.push(consumer);
      }

      this.options.logger.info(
        { consumer_groups: (this.options.consumers ?? []).map((c) => c.groupId) },
        'messaging_runtime_started',
      );
    } catch (err) {
      if (this.stopped) return;
      this.options.logger.warn({ err }, 'messaging_runtime_connect_failed_retrying');
      const retry = setTimeout(() => void this.startWithRetry(), 5_000);
      retry.unref?.();
    }
  }

  async onModuleDestroy(): Promise<void> {
    this.stopped = true;
    this.outboxWorker?.stop();
    await Promise.all(this.consumers.map((c) => c.disconnect().catch(() => undefined)));
    await this.producer?.disconnect().catch(() => undefined);
  }
}
