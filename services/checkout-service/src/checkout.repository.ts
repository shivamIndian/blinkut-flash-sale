import { createHash, randomUUID } from 'node:crypto';
import type { Pool, PoolClient } from 'pg';
import { KAFKA_TOPICS, type EventEnvelope, type OrderStatus } from '@blinkut/contracts';
import { withTransaction } from '@blinkut/database';
import { claimProcessedEvent, insertOutboxEvent } from '@blinkut/outbox';

const PRODUCER = 'checkout-service';
const CHECKOUT_ENDPOINT = '/api/checkout';

export interface OrderRecord {
  id: string;
  user_id: string;
  reservation_id: string;
  store_id: string;
  product_id: string;
  qty: number;
  amount_paise: number;
  currency: string;
  idempotency_key: string;
  payment_id: string | null;
  payment_idempotency_key: string;
  status: OrderStatus;
  failure_reason: string | null;
  payment_timeout_at: Date | null;
  correlation_id: string;
  trace_id: string | null;
  version: string;
  created_at: Date;
  updated_at: Date;
  confirmed_at: Date | null;
  completed_at: Date | null;
}

export interface OrderResponseBody {
  id: string;
  status: OrderStatus;
  reservation_id: string;
  store_id: string;
  product_id: string;
  qty: number;
  amount_paise: number;
  currency: string;
  payment_id: string | null;
  failure_reason: string | null;
  created_at: string;
  updated_at: string;
  confirmed_at: string | null;
}

export function formatOrder(order: OrderRecord): OrderResponseBody {
  return {
    id: order.id,
    status: order.status,
    reservation_id: order.reservation_id,
    store_id: order.store_id,
    product_id: order.product_id,
    qty: order.qty,
    amount_paise: order.amount_paise,
    currency: order.currency.trim(),
    payment_id: order.payment_id,
    failure_reason: order.failure_reason,
    created_at: order.created_at.toISOString(),
    updated_at: order.updated_at.toISOString(),
    confirmed_at: order.confirmed_at ? order.confirmed_at.toISOString() : null,
  };
}

export function hashCheckoutBody(reservationId: string): string {
  return createHash('sha256').update(reservationId, 'utf8').digest('hex');
}

export class CheckoutRepository {
  constructor(private readonly pool: Pool) {}

  async getOrderById(orderId: string): Promise<OrderRecord | null> {
    const res = await this.pool.query<OrderRecord>('SELECT * FROM orders WHERE id = $1', [orderId]);
    return res.rows[0] ?? null;
  }

  async getOrderByReservationId(reservationId: string): Promise<OrderRecord | null> {
    const res = await this.pool.query<OrderRecord>(
      'SELECT * FROM orders WHERE reservation_id = $1',
      [reservationId],
    );
    return res.rows[0] ?? null;
  }

  async getOrderTransitions(orderId: string) {
    const res = await this.pool.query<{
      from_status: string | null;
      to_status: string;
      reason: string;
      created_at: Date;
    }>(
      'SELECT from_status, to_status, reason, created_at FROM order_state_transitions WHERE order_id = $1 ORDER BY id ASC',
      [orderId],
    );
    return res.rows;
  }

  async checkOrClaimIdempotency(input: {
    userId: string;
    idempotencyKey: string;
    requestHash: string;
    ttlHours: number;
  }): Promise<
    | { state: 'NEW' }
    | { state: 'COMPLETED'; statusCode: number; body: OrderResponseBody }
    | { state: 'CONFLICT' }
    | { state: 'IN_PROGRESS'; orderId: string | null }
  > {
    return withTransaction(this.pool, async (client) => {
      await client.query('SELECT pg_advisory_xact_lock(hashtext($1))', [
        `chk-idem:${input.userId}:${input.idempotencyKey}`,
      ]);
      const existing = await client.query<{
        request_hash: string;
        state: 'IN_PROGRESS' | 'COMPLETED';
        order_id: string | null;
        response_status: number | null;
        response_body: OrderResponseBody | null;
        locked_until: Date | null;
      }>(
        `SELECT request_hash, state, order_id, response_status, response_body, locked_until
           FROM idempotency_keys
          WHERE user_id = $1 AND idempotency_key = $2 AND endpoint = $3`,
        [input.userId, input.idempotencyKey, CHECKOUT_ENDPOINT],
      );
      const found = existing.rows[0];
      if (found) {
        if (found.request_hash !== input.requestHash) {
          return { state: 'CONFLICT' };
        }
        if (found.state === 'COMPLETED' && found.response_status && found.response_body) {
          return {
            state: 'COMPLETED',
            statusCode: found.response_status,
            body: found.response_body,
          };
        }
        // Reclaim stale IN_PROGRESS lease (>30s old, e.g., after crash)
        if (found.locked_until && found.locked_until.getTime() < Date.now()) {
          await client.query(
            `UPDATE idempotency_keys SET locked_until = now() + interval '30 seconds', updated_at = now()
              WHERE user_id = $1 AND idempotency_key = $2 AND endpoint = $3`,
            [input.userId, input.idempotencyKey, CHECKOUT_ENDPOINT],
          );
          return { state: 'IN_PROGRESS', orderId: found.order_id };
        }
        return { state: 'IN_PROGRESS', orderId: found.order_id };
      }

      await client.query(
        `INSERT INTO idempotency_keys (
           user_id, idempotency_key, endpoint, request_hash, state, locked_until, expires_at
         ) VALUES (
           $1, $2, $3, $4, 'IN_PROGRESS', now() + interval '30 seconds',
           now() + ($5 || ' hours')::interval
         )`,
        [
          input.userId,
          input.idempotencyKey,
          CHECKOUT_ENDPOINT,
          input.requestHash,
          String(input.ttlHours),
        ],
      );
      return { state: 'NEW' };
    });
  }

  async releaseIdempotencyClaim(userId: string, idempotencyKey: string): Promise<void> {
    await this.pool.query(
      `DELETE FROM idempotency_keys
        WHERE user_id = $1 AND idempotency_key = $2 AND endpoint = $3 AND state = 'IN_PROGRESS' AND order_id IS NULL`,
      [userId, idempotencyKey, CHECKOUT_ENDPOINT],
    );
  }

  async createInitiatedOrder(input: {
    userId: string;
    reservationId: string;
    storeId: string;
    productId: string;
    qty: number;
    amountPaise: number;
    currency: string;
    idempotencyKey: string;
    correlationId: string;
    traceId?: string | null;
  }): Promise<OrderRecord> {
    return withTransaction(this.pool, async (client) => {
      const existing = await client.query<OrderRecord>(
        'SELECT * FROM orders WHERE reservation_id = $1 OR (user_id = $2 AND idempotency_key = $3)',
        [input.reservationId, input.userId, input.idempotencyKey],
      );
      if (existing.rows[0]) {
        return existing.rows[0];
      }

      const orderId = randomUUID();
      const paymentIdempotencyKey = `checkout-${orderId}`;
      const ins = await client.query<OrderRecord>(
        `INSERT INTO orders (
           id, user_id, reservation_id, store_id, product_id, qty, amount_paise, currency,
           idempotency_key, payment_idempotency_key, status, correlation_id, trace_id, version
         ) VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,'INITIATED',$11,$12,1)
         RETURNING *`,
        [
          orderId,
          input.userId,
          input.reservationId,
          input.storeId,
          input.productId,
          input.qty,
          input.amountPaise,
          input.currency,
          input.idempotencyKey,
          paymentIdempotencyKey,
          input.correlationId,
          input.traceId ?? null,
        ],
      );
      const order = ins.rows[0]!;

      await client.query(
        `INSERT INTO order_state_transitions (order_id, from_status, to_status, reason, correlation_id)
         VALUES ($1, NULL, 'INITIATED', 'CHECKOUT_REQUESTED', $2)`,
        [order.id, input.correlationId],
      );

      await client.query(
        `UPDATE idempotency_keys
            SET order_id = $4, updated_at = now()
          WHERE user_id = $1 AND idempotency_key = $2 AND endpoint = $3`,
        [input.userId, input.idempotencyKey, CHECKOUT_ENDPOINT, order.id],
      );

      return order;
    });
  }

  async markPaymentPending(input: {
    orderId: string;
    paymentId: string;
    paymentTimeoutSeconds: number;
    correlationId: string;
    traceId?: string | null;
  }): Promise<OrderRecord> {
    return withTransaction(this.pool, async (client) => {
      const sel = await client.query<OrderRecord>('SELECT * FROM orders WHERE id = $1 FOR UPDATE', [
        input.orderId,
      ]);
      const order = sel.rows[0]!;
      if (order.status !== 'INITIATED') {
        return order;
      }

      const upd = await client.query<OrderRecord>(
        `UPDATE orders
            SET payment_id = $2,
                status = 'PAYMENT_PENDING',
                payment_timeout_at = now() + ($3 || ' seconds')::interval,
                version = version + 1,
                updated_at = now()
          WHERE id = $1
          RETURNING *`,
        [order.id, input.paymentId, String(input.paymentTimeoutSeconds)],
      );
      const updated = upd.rows[0]!;

      await client.query(
        `INSERT INTO order_state_transitions (order_id, from_status, to_status, reason, correlation_id)
         VALUES ($1, 'INITIATED', 'PAYMENT_PENDING', 'PAYMENT_INITIATED', $2)`,
        [updated.id, input.correlationId],
      );

      await insertOutboxEvent(client, {
        topic: KAFKA_TOPICS.ORDER_EVENTS,
        partitionKey: updated.id,
        aggregateType: 'order',
        aggregateId: updated.id,
        aggregateVersion: updated.version,
        eventType: 'order.created',
        producer: PRODUCER,
        correlationId: input.correlationId,
        traceId: input.traceId ?? null,
        payload: {
          order_id: updated.id,
          user_id: updated.user_id,
          reservation_id: updated.reservation_id,
          store_id: updated.store_id,
          product_id: updated.product_id,
          qty: updated.qty,
          amount_paise: updated.amount_paise,
          currency: updated.currency.trim(),
          status: 'PAYMENT_PENDING',
          payment_id: input.paymentId,
          payment_timeout_at: updated.payment_timeout_at!.toISOString(),
        },
      });

      const body = formatOrder(updated);
      await client.query(
        `UPDATE idempotency_keys
            SET state = 'COMPLETED',
                order_id = $4,
                response_status = 201,
                response_body = $5::jsonb,
                locked_until = NULL,
                updated_at = now()
          WHERE user_id = $1 AND idempotency_key = $2 AND endpoint = $3`,
        [
          updated.user_id,
          updated.idempotency_key,
          CHECKOUT_ENDPOINT,
          updated.id,
          JSON.stringify(body),
        ],
      );

      return updated;
    });
  }

  private async transitionLockedOrder(
    client: PoolClient,
    order: OrderRecord,
    toStatus: OrderStatus,
    reason: string,
    opts: {
      triggerEventId?: string | null;
      correlationId: string;
      traceId?: string | null;
      failureReason?: string | null;
      outboxEventType?: string;
      outboxPayload?: Record<string, unknown>;
    },
  ): Promise<OrderRecord> {
    const isTerminal =
      toStatus === 'CONFIRMED' ||
      toStatus === 'CANCELLED' ||
      toStatus === 'TIMED_OUT' ||
      toStatus === 'REFUNDED';

    const upd = await client.query<OrderRecord>(
      `UPDATE orders
          SET status = $2,
              failure_reason = COALESCE($3, failure_reason),
              confirmed_at = CASE WHEN $2 = 'CONFIRMED' THEN COALESCE(confirmed_at, now()) ELSE confirmed_at END,
              completed_at = CASE WHEN $4 THEN COALESCE(completed_at, now()) ELSE completed_at END,
              version = version + 1,
              updated_at = now()
        WHERE id = $1
        RETURNING *`,
      [order.id, toStatus, opts.failureReason ?? null, isTerminal],
    );
    const updated = upd.rows[0]!;

    await client.query(
      `INSERT INTO order_state_transitions (
         order_id, from_status, to_status, reason, trigger_event_id, correlation_id
       ) VALUES ($1,$2,$3,$4,$5,$6)`,
      [updated.id, order.status, toStatus, reason, opts.triggerEventId ?? null, opts.correlationId],
    );

    if (opts.outboxEventType && opts.outboxPayload) {
      await insertOutboxEvent(client, {
        topic: KAFKA_TOPICS.ORDER_EVENTS,
        partitionKey: updated.id,
        aggregateType: 'order',
        aggregateId: updated.id,
        aggregateVersion: updated.version,
        eventType: opts.outboxEventType,
        producer: PRODUCER,
        correlationId: opts.correlationId,
        traceId: opts.traceId ?? null,
        payload: opts.outboxPayload,
      });
    }

    return updated;
  }

  async claimEvent(
    envelope: EventEnvelope,
    consumerGroup: string,
    topic: string,
  ): Promise<boolean> {
    return withTransaction(this.pool, (client) =>
      claimProcessedEvent(client, {
        eventId: envelope.event_id,
        consumerGroup,
        topic,
        partitionId: 0,
        offset: 0,
      }),
    );
  }

  async transitionOrderState(
    orderId: string,
    allowedFrom: OrderStatus[],
    toStatus: OrderStatus,
    reason: string,
    opts: {
      triggerEventId?: string | null;
      correlationId: string;
      traceId?: string | null;
      failureReason?: string | null;
      outboxEventType?: string;
      outboxPayload?: (updated: OrderRecord) => Record<string, unknown>;
    },
  ): Promise<OrderRecord | null> {
    return withTransaction(this.pool, async (client) => {
      const sel = await client.query<OrderRecord>('SELECT * FROM orders WHERE id = $1 FOR UPDATE', [
        orderId,
      ]);
      const order = sel.rows[0];
      if (!order) return null;
      if (!allowedFrom.includes(order.status)) {
        return order;
      }

      const prePayload = opts.outboxPayload ? opts.outboxPayload(order) : undefined;
      return this.transitionLockedOrder(client, order, toStatus, reason, {
        triggerEventId: opts.triggerEventId,
        correlationId: opts.correlationId,
        traceId: opts.traceId,
        failureReason: opts.failureReason,
        outboxEventType: opts.outboxEventType,
        outboxPayload: prePayload,
      });
    });
  }

  async findTimedOutPendingOrders(limit = 50): Promise<OrderRecord[]> {
    const res = await this.pool.query<OrderRecord>(
      `SELECT * FROM orders
        WHERE status = 'PAYMENT_PENDING'
          AND payment_timeout_at IS NOT NULL
          AND payment_timeout_at <= now()
        ORDER BY payment_timeout_at ASC
        LIMIT $1`,
      [limit],
    );
    return res.rows;
  }

  async findRecoverableInFlightOrders(olderThanSeconds = 5, limit = 50): Promise<OrderRecord[]> {
    const res = await this.pool.query<OrderRecord>(
      `SELECT * FROM orders
        WHERE status IN ('INITIATED', 'RECONCILING', 'CONFIRMING_INVENTORY', 'RELEASING_INVENTORY', 'COMPENSATING_REFUND')
          AND updated_at <= now() - ($1 || ' seconds')::interval
        ORDER BY updated_at ASC
        LIMIT $2`,
      [String(olderThanSeconds), limit],
    );
    return res.rows;
  }
}
