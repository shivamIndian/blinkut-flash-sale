import { randomUUID } from 'node:crypto';
import type { Pool } from 'pg';
import { KAFKA_TOPICS, type EventEnvelope } from '@blinkut/contracts';
import { withTransaction } from '@blinkut/database';
import { claimProcessedEvent, insertOutboxEvent } from '@blinkut/outbox';
import type { ConsumedRecordMeta } from '@blinkut/messaging';

type TemplateType = 'ORDER_CONFIRMED' | 'ORDER_CANCELLED' | 'ORDER_TIMED_OUT' | 'PAYMENT_REFUNDED';
type Channel = 'EMAIL' | 'SMS' | 'PUSH' | 'WEBHOOK_SINK';

export interface NotificationRecord {
  id: string;
  source_event_id: string;
  order_id: string;
  user_id: string;
  channel: Channel;
  template_type: TemplateType;
  status: 'PENDING' | 'SENT' | 'FAILED';
  attempts: number;
  correlation_id: string;
  created_at: Date;
  sent_at: Date | null;
}

export type DispatchSinkFn = (record: {
  orderId: string;
  userId: string;
  channel: Channel;
  templateType: TemplateType;
  payload: Record<string, unknown>;
}) => Promise<void>;

const TEMPLATE_BY_EVENT: Record<string, TemplateType | undefined> = {
  'order.confirmed': 'ORDER_CONFIRMED',
  'order.cancelled': 'ORDER_CANCELLED',
  'order.timed_out': 'ORDER_TIMED_OUT',
  'order.refunded': 'PAYMENT_REFUNDED',
  'payment.refunded': 'PAYMENT_REFUNDED',
};

export class NotificationRepository {
  constructor(
    private readonly pool: Pool,
    private readonly sink: DispatchSinkFn = async () => undefined,
  ) {}

  /**
   * Idempotently records and dispatches a customer notification inside one transaction.
   * Protected by BOTH processed_events(event_id) Inbox AND UNIQUE(order_id, template_type, channel).
   * If the sink throws, the transaction rolls back so retry can re-attempt cleanly without losing state.
   */
  async processEvent(
    envelope: EventEnvelope,
    meta: ConsumedRecordMeta,
    consumerGroup = 'notification-worker',
    channel: Channel = 'EMAIL',
  ): Promise<{ dispatched: boolean; duplicate: boolean; notificationId?: string }> {
    const templateType = TEMPLATE_BY_EVENT[envelope.event_type];
    if (!templateType) {
      return { dispatched: false, duplicate: false };
    }

    const payload = envelope.payload as { order_id?: string; user_id?: string };
    const orderId = payload.order_id;
    const userId = payload.user_id ?? 'unknown';
    if (!orderId) {
      throw new Error(`Missing order_id in ${envelope.event_type} (${envelope.event_id})`);
    }

    return withTransaction(this.pool, async (client) => {
      const claimed = await claimProcessedEvent(client, {
        eventId: envelope.event_id,
        consumerGroup,
        topic: meta.topic,
        partitionId: meta.partition,
        offset: meta.offset,
      });
      if (!claimed) {
        return { dispatched: false, duplicate: true };
      }

      const notificationId = randomUUID();
      const ins = await client.query<{ id: string }>(
        `INSERT INTO notifications (
           id, source_event_id, order_id, user_id, channel, template_type,
           status, payload, attempts, correlation_id, trace_id, version, sent_at
         ) VALUES ($1,$2,$3,$4,$5,$6,'SENT',$7::jsonb,1,$8,$9,1,now())
         ON CONFLICT (order_id, template_type, channel) DO NOTHING
         RETURNING id`,
        [
          notificationId,
          envelope.event_id,
          orderId,
          userId,
          channel,
          templateType,
          JSON.stringify(envelope.payload),
          envelope.correlation_id,
          envelope.trace_id ?? null,
        ],
      );

      if (ins.rowCount === 0) {
        return { dispatched: false, duplicate: true };
      }

      // If sink fails, throw -> tx rolls back processed_events + notifications so retry runs cleanly
      await this.sink({
        orderId,
        userId,
        channel,
        templateType,
        payload: envelope.payload,
      });

      await insertOutboxEvent(client, {
        topic: KAFKA_TOPICS.NOTIFICATION_EVENTS,
        partitionKey: orderId,
        aggregateType: 'notification',
        aggregateId: notificationId,
        aggregateVersion: 1,
        eventType: 'notification.dispatched',
        producer: 'notification-worker',
        correlationId: envelope.correlation_id,
        traceId: envelope.trace_id ?? null,
        payload: {
          notification_id: notificationId,
          order_id: orderId,
          user_id: userId,
          channel,
          template_type: templateType,
          status: 'SENT',
          sent_at: new Date().toISOString(),
        },
      });

      return { dispatched: true, duplicate: false, notificationId };
    });
  }

  async getByOrderId(orderId: string): Promise<NotificationRecord[]> {
    const res = await this.pool.query<NotificationRecord>(
      'SELECT * FROM notifications WHERE order_id = $1 ORDER BY created_at ASC',
      [orderId],
    );
    return res.rows;
  }
}
