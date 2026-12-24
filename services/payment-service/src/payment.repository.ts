import { createHash, randomUUID } from 'node:crypto';
import type { Pool } from 'pg';
import { KAFKA_TOPICS, type PaymentStatus } from '@blinkut/contracts';
import { withTransaction } from '@blinkut/database';
import { insertOutboxEvent } from '@blinkut/outbox';

const PRODUCER = 'payment-service';

export interface PaymentRecord {
  id: string;
  order_id: string;
  user_id: string;
  amount_paise: number;
  currency: string;
  payment_idempotency_key: string;
  provider_ref: string | null;
  status: PaymentStatus;
  failure_code: string | null;
  failure_message: string | null;
  correlation_id: string;
  trace_id: string | null;
  version: string;
  created_at: Date;
  updated_at: Date;
  settled_at: Date | null;
}

export interface CreatePaymentInput {
  orderId: string;
  userId: string;
  amountPaise: number;
  currency: string;
  paymentIdempotencyKey: string;
  mockDelayMs: number;
  mockFailureRate: number;
  mockOutcome?: 'SUCCEEDED' | 'FAILED' | 'TIMEOUT';
  correlationId: string;
  traceId?: string | null;
}

export interface VerifiedWebhookPayload {
  event_id: string;
  event_type: 'payment.succeeded' | 'payment.failed' | 'payment.refunded' | 'payment.voided';
  payment_id: string;
  order_id: string;
  provider_ref?: string;
  amount_paise?: number;
  currency?: string;
  failure_code?: string | null;
  failure_message?: string | null;
  occurred_at: string;
}

export interface OutboundWebhookJob {
  id: string;
  payment_id: string;
  provider_event_id: string;
  event_type: string;
  payload: Record<string, unknown>;
  attempts: number;
  max_attempts: number;
}

export class PaymentRepository {
  constructor(private readonly pool: Pool) {}

  async getById(id: string): Promise<PaymentRecord | null> {
    const res = await this.pool.query<PaymentRecord>('SELECT * FROM payments WHERE id = $1', [id]);
    return res.rows[0] ?? null;
  }

  async getByOrderId(orderId: string): Promise<PaymentRecord | null> {
    const res = await this.pool.query<PaymentRecord>('SELECT * FROM payments WHERE order_id = $1', [
      orderId,
    ]);
    return res.rows[0] ?? null;
  }

  async getByIdempotencyKey(key: string): Promise<PaymentRecord | null> {
    const res = await this.pool.query<PaymentRecord>(
      'SELECT * FROM payments WHERE payment_idempotency_key = $1',
      [key],
    );
    return res.rows[0] ?? null;
  }

  /**
   * Idempotently creates a payment intent and queues a mock outbound signed webhook job
   * (unless mockOutcome === 'TIMEOUT', simulating a silent/dropped provider response).
   */
  async createPaymentIntent(
    input: CreatePaymentInput,
  ): Promise<{ payment: PaymentRecord; replayed: boolean }> {
    return withTransaction(this.pool, async (client) => {
      await client.query('SELECT pg_advisory_xact_lock(hashtext($1))', [
        `pay-idem:${input.paymentIdempotencyKey}`,
      ]);

      const existing = await client.query<PaymentRecord>(
        'SELECT * FROM payments WHERE payment_idempotency_key = $1 OR order_id = $2',
        [input.paymentIdempotencyKey, input.orderId],
      );
      if (existing.rows[0]) {
        return { payment: existing.rows[0], replayed: true };
      }

      const paymentId = randomUUID();
      const providerRef = `prov_${paymentId.slice(0, 12)}`;
      const ins = await client.query<PaymentRecord>(
        `INSERT INTO payments (
           id, order_id, user_id, amount_paise, currency, payment_idempotency_key,
           provider_ref, status, correlation_id, trace_id, version
         ) VALUES ($1,$2,$3,$4,$5,$6,$7,'PENDING',$8,$9,1)
         RETURNING *`,
        [
          paymentId,
          input.orderId,
          input.userId,
          input.amountPaise,
          input.currency,
          input.paymentIdempotencyKey,
          providerRef,
          input.correlationId,
          input.traceId ?? null,
        ],
      );
      const payment = ins.rows[0]!;

      await insertOutboxEvent(client, {
        topic: KAFKA_TOPICS.PAYMENT_EVENTS,
        partitionKey: payment.order_id,
        aggregateType: 'payment',
        aggregateId: payment.id,
        aggregateVersion: 1,
        eventType: 'payment.initiated',
        producer: PRODUCER,
        correlationId: input.correlationId,
        traceId: input.traceId ?? null,
        payload: {
          payment_id: payment.id,
          order_id: payment.order_id,
          user_id: payment.user_id,
          amount_paise: payment.amount_paise,
          currency: payment.currency.trim(),
          payment_idempotency_key: payment.payment_idempotency_key,
        },
      });

      const outcome =
        input.mockOutcome ?? (Math.random() < input.mockFailureRate ? 'FAILED' : 'SUCCEEDED');

      if (outcome !== 'TIMEOUT') {
        const providerEventId = `evt_${randomUUID()}`;
        const eventType = outcome === 'SUCCEEDED' ? 'payment.succeeded' : 'payment.failed';
        const webhookPayload: VerifiedWebhookPayload = {
          event_id: providerEventId,
          event_type: eventType,
          payment_id: payment.id,
          order_id: payment.order_id,
          provider_ref: providerRef,
          amount_paise: payment.amount_paise,
          currency: payment.currency.trim(),
          failure_code: outcome === 'FAILED' ? 'INSUFFICIENT_FUNDS' : null,
          failure_message: outcome === 'FAILED' ? 'Simulated mock provider decline.' : null,
          occurred_at: new Date().toISOString(),
        };
        await client.query(
          `INSERT INTO outbound_webhook_jobs (
             id, payment_id, provider_event_id, event_type, payload, status, scheduled_at
           ) VALUES ($1,$2,$3,$4,$5::jsonb,'PENDING', now() + ($6 || ' milliseconds')::interval)`,
          [
            randomUUID(),
            payment.id,
            providerEventId,
            eventType,
            JSON.stringify(webhookPayload),
            String(Math.max(0, input.mockDelayMs)),
          ],
        );
      }

      return { payment, replayed: false };
    });
  }

  /**
   * Idempotently processes an already HMAC-verified webhook payload.
   * Commits webhook_deliveries + payment transition + outbox_events in ONE transaction.
   */
  async recordVerifiedWebhook(input: {
    rawBody: Buffer;
    signatureTimestamp: number;
    payload: VerifiedWebhookPayload;
    correlationId: string;
    traceId?: string | null;
  }): Promise<{ duplicate: boolean; eventId: string; transitioned: boolean }> {
    const sha256 = createHash('sha256').update(input.rawBody).digest('hex');

    return withTransaction(this.pool, async (client) => {
      // Check payment existence and lock first to serialize concurrent webhooks for the same payment
      const payRes = await client.query<PaymentRecord>(
        'SELECT * FROM payments WHERE id = $1 FOR UPDATE',
        [input.payload.payment_id],
      );
      const payment = payRes.rows[0];

      // Deduplicate strictly on provider_event_id
      const deliveryIns = await client.query<{ id: string }>(
        `INSERT INTO webhook_deliveries (
           provider_event_id, payment_id, event_type, signature_timestamp,
           payload_sha256, raw_payload, processing_status
         ) VALUES ($1,$2,$3,$4,$5,$6,'PROCESSED')
         ON CONFLICT (provider_event_id) DO NOTHING
         RETURNING id`,
        [
          input.payload.event_id,
          payment ? payment.id : null,
          input.payload.event_type,
          input.signatureTimestamp,
          sha256,
          input.rawBody,
        ],
      );

      if (deliveryIns.rowCount === 0) {
        return { duplicate: true, eventId: input.payload.event_id, transitioned: false };
      }

      if (!payment || payment.order_id !== input.payload.order_id) {
        await client.query(
          "UPDATE webhook_deliveries SET processing_status = 'IGNORED' WHERE id = $1",
          [deliveryIns.rows[0]!.id],
        );
        return { duplicate: false, eventId: input.payload.event_id, transitioned: false };
      }

      if (input.payload.event_type === 'payment.succeeded') {
        // Allow transitioning PENDING, INITIATED, or TIMED_OUT (late capture!) -> SUCCEEDED
        // Never double-transition already SUCCEEDED / REFUNDED / VOIDED payments.
        if (
          payment.status === 'PENDING' ||
          payment.status === 'INITIATED' ||
          payment.status === 'TIMED_OUT' ||
          payment.status === 'FAILED'
        ) {
          const upd = await client.query<PaymentRecord>(
            `UPDATE payments
                SET status = 'SUCCEEDED',
                    provider_ref = COALESCE($2, provider_ref),
                    settled_at = now(),
                    version = version + 1,
                    updated_at = now()
              WHERE id = $1
              RETURNING *`,
            [payment.id, input.payload.provider_ref ?? null],
          );
          const updated = upd.rows[0]!;
          await insertOutboxEvent(client, {
            topic: KAFKA_TOPICS.PAYMENT_EVENTS,
            partitionKey: updated.order_id,
            aggregateType: 'payment',
            aggregateId: updated.id,
            aggregateVersion: updated.version,
            eventType: 'payment.succeeded',
            producer: PRODUCER,
            correlationId: input.correlationId,
            traceId: input.traceId ?? null,
            payload: {
              payment_id: updated.id,
              order_id: updated.order_id,
              provider_event_id: input.payload.event_id,
              provider_ref: updated.provider_ref,
              amount_paise: updated.amount_paise,
              currency: updated.currency.trim(),
              settled_at: updated.settled_at!.toISOString(),
            },
          });
          return { duplicate: false, eventId: input.payload.event_id, transitioned: true };
        }
        return { duplicate: false, eventId: input.payload.event_id, transitioned: false };
      }

      if (input.payload.event_type === 'payment.failed') {
        if (payment.status === 'PENDING' || payment.status === 'INITIATED') {
          const upd = await client.query<PaymentRecord>(
            `UPDATE payments
                SET status = 'FAILED',
                    failure_code = $2,
                    failure_message = $3,
                    settled_at = now(),
                    version = version + 1,
                    updated_at = now()
              WHERE id = $1
              RETURNING *`,
            [
              payment.id,
              input.payload.failure_code ?? 'DECLINED',
              input.payload.failure_message ?? null,
            ],
          );
          const updated = upd.rows[0]!;
          await insertOutboxEvent(client, {
            topic: KAFKA_TOPICS.PAYMENT_EVENTS,
            partitionKey: updated.order_id,
            aggregateType: 'payment',
            aggregateId: updated.id,
            aggregateVersion: updated.version,
            eventType: 'payment.failed',
            producer: PRODUCER,
            correlationId: input.correlationId,
            traceId: input.traceId ?? null,
            payload: {
              payment_id: updated.id,
              order_id: updated.order_id,
              provider_event_id: input.payload.event_id,
              failure_code: updated.failure_code ?? 'DECLINED',
              failure_message: updated.failure_message,
              failed_at: updated.settled_at!.toISOString(),
            },
          });
          return { duplicate: false, eventId: input.payload.event_id, transitioned: true };
        }
        return { duplicate: false, eventId: input.payload.event_id, transitioned: false };
      }

      return { duplicate: false, eventId: input.payload.event_id, transitioned: false };
    });
  }

  /**
   * Idempotently marks a PENDING/INITIATED payment as TIMED_OUT during reconciliation.
   */
  async markTimedOut(paymentId: string): Promise<PaymentRecord | null> {
    return withTransaction(this.pool, async (client) => {
      const sel = await client.query<PaymentRecord>(
        'SELECT * FROM payments WHERE id = $1 FOR UPDATE',
        [paymentId],
      );
      const payment = sel.rows[0];
      if (!payment) return null;
      if (payment.status !== 'PENDING' && payment.status !== 'INITIATED') {
        return payment;
      }
      const upd = await client.query<PaymentRecord>(
        `UPDATE payments
            SET status = 'TIMED_OUT',
                failure_code = 'TIMEOUT',
                version = version + 1,
                updated_at = now()
          WHERE id = $1
          RETURNING *`,
        [paymentId],
      );
      return upd.rows[0]!;
    });
  }

  /**
   * Safely refunds (if captured/SUCCEEDED) or voids (if pending/unsettled) a payment exactly once.
   */
  async compensatePayment(input: {
    paymentId: string;
    orderId: string;
    reason: string;
    correlationId: string;
    traceId?: string | null;
  }): Promise<{
    status: 'REFUNDED' | 'VOIDED';
    compensationType: 'REFUND' | 'VOID';
    alreadyCompensated: boolean;
  } | null> {
    return withTransaction(this.pool, async (client) => {
      const sel = await client.query<PaymentRecord>(
        'SELECT * FROM payments WHERE id = $1 FOR UPDATE',
        [input.paymentId],
      );
      const payment = sel.rows[0];
      if (!payment || payment.order_id !== input.orderId) return null;

      if (payment.status === 'REFUNDED' || payment.status === 'VOIDED') {
        return {
          status: payment.status,
          compensationType: payment.status === 'REFUNDED' ? 'REFUND' : 'VOID',
          alreadyCompensated: true,
        };
      }

      const compensationType: 'REFUND' | 'VOID' =
        payment.status === 'SUCCEEDED' ? 'REFUND' : 'VOID';
      const targetStatus: 'REFUNDED' | 'VOIDED' =
        compensationType === 'REFUND' ? 'REFUNDED' : 'VOIDED';
      const refundId = randomUUID();
      const refundKey = `refund-${input.orderId}-${compensationType}`;

      await client.query(
        `INSERT INTO payment_refunds (
           id, payment_id, order_id, compensation_type, refund_idempotency_key,
           amount_paise, reason, status
         ) VALUES ($1,$2,$3,$4,$5,$6,$7,'SUCCEEDED')
         ON CONFLICT (payment_id, compensation_type) DO NOTHING`,
        [
          refundId,
          payment.id,
          payment.order_id,
          compensationType,
          refundKey,
          payment.amount_paise,
          input.reason,
        ],
      );

      const upd = await client.query<PaymentRecord>(
        `UPDATE payments
            SET status = $2,
                version = version + 1,
                updated_at = now()
          WHERE id = $1
          RETURNING *`,
        [payment.id, targetStatus],
      );
      const updated = upd.rows[0]!;

      await insertOutboxEvent(client, {
        topic: KAFKA_TOPICS.PAYMENT_EVENTS,
        partitionKey: updated.order_id,
        aggregateType: 'payment',
        aggregateId: updated.id,
        aggregateVersion: updated.version,
        eventType: 'payment.refunded',
        producer: PRODUCER,
        correlationId: input.correlationId,
        traceId: input.traceId ?? null,
        payload: {
          refund_id: refundId,
          payment_id: updated.id,
          order_id: updated.order_id,
          compensation_type: compensationType,
          amount_paise: updated.amount_paise,
          currency: updated.currency.trim(),
          reason: input.reason,
          refunded_at: new Date().toISOString(),
        },
      });

      return { status: targetStatus, compensationType, alreadyCompensated: false };
    });
  }

  async claimDueOutboundWebhooks(limit = 20): Promise<OutboundWebhookJob[]> {
    return withTransaction(this.pool, async (client) => {
      const res = await client.query<OutboundWebhookJob>(
        `SELECT id, payment_id, provider_event_id, event_type, payload, attempts, max_attempts
           FROM outbound_webhook_jobs
          WHERE status = 'PENDING'
            AND scheduled_at <= now()
          ORDER BY scheduled_at ASC
          LIMIT $1
          FOR UPDATE SKIP LOCKED`,
        [limit],
      );
      return res.rows;
    });
  }

  async markOutboundWebhookSent(jobId: string, statusCode: number): Promise<void> {
    await this.pool.query(
      `UPDATE outbound_webhook_jobs
          SET status = 'SENT',
              attempts = attempts + 1,
              last_status_code = $2,
              last_error = NULL,
              sent_at = now()
        WHERE id = $1`,
      [jobId, statusCode],
    );
  }

  async markOutboundWebhookFailed(
    jobId: string,
    attempts: number,
    maxAttempts: number,
    statusCode: number | null,
    errorMsg: string,
  ): Promise<void> {
    const nextAttempts = attempts + 1;
    const isDead = nextAttempts >= maxAttempts;
    const backoffSec = Math.min(30, Math.pow(2, nextAttempts));
    await this.pool.query(
      `UPDATE outbound_webhook_jobs
          SET status = $2,
              attempts = $3,
              last_status_code = $4,
              last_error = $5,
              scheduled_at = CASE WHEN $2 = 'PENDING' THEN now() + ($6 || ' seconds')::interval ELSE scheduled_at END
        WHERE id = $1`,
      [
        jobId,
        isDead ? 'DEAD_LETTER' : 'PENDING',
        nextAttempts,
        statusCode,
        errorMsg.slice(0, 500),
        String(backoffSec),
      ],
    );
  }
}
