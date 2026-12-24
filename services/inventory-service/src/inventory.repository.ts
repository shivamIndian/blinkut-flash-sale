import { createHash, randomUUID } from 'node:crypto';
import type { Pool, PoolClient } from 'pg';
import { KAFKA_TOPICS, type ReservationStatus } from '@blinkut/contracts';
import { withTransaction } from '@blinkut/database';
import { insertOutboxEvent } from '@blinkut/outbox';

const PRODUCER = 'inventory-service';

export interface InventoryItemRecord {
  store_id: string;
  product_id: string;
  product_name: string;
  description: string;
  price_paise: number;
  currency: string;
  total_qty: number;
  available_qty: number;
  reserved_qty: number;
  confirmed_qty: number;
  is_flash_sale: boolean;
  version: string;
  reset_epoch: number;
  updated_at: Date;
}

export interface ReservationRecord {
  id: string;
  store_id: string;
  product_id: string;
  user_id: string;
  qty: number;
  status: ReservationStatus;
  expires_at: Date;
  order_id: string | null;
  transition_reason: string | null;
  version: string;
  reset_epoch: number;
  created_at: Date;
  transitioned_at: Date | null;
}

export interface UpsertStockInput {
  storeId: string;
  productId: string;
  productName?: string;
  description?: string;
  pricePaise?: number;
  currency?: string;
  totalQty: number;
  isFlashSale?: boolean;
  correlationId: string;
  traceId?: string | null;
  reason?: string;
}

export interface ReserveInput {
  storeId: string;
  productId: string;
  userId: string;
  qty: number;
  ttlSeconds: number;
  idempotencyKey?: string;
  correlationId: string;
  traceId?: string | null;
}

export type ReserveOutcome =
  | {
      ok: true;
      reservationId: string;
      expiresAt: Date;
      replayed: boolean;
      availableQty: number;
      reservedQty: number;
    }
  | { ok: false; reason: 'SOLD_OUT' | 'NOT_FOUND' | 'IDEMPOTENCY_CONFLICT' };

export type ConfirmOutcome =
  | { ok: true; reservation: ReservationRecord; alreadyConfirmed: boolean }
  | { ok: false; reason: 'NOT_FOUND' | 'EXPIRED' | 'RELEASED' | 'ORDER_MISMATCH' };

export type ReleaseOutcome =
  | { ok: true; reservation: ReservationRecord; alreadyTerminal: boolean }
  | { ok: false; reason: 'NOT_FOUND' | 'CONFIRMED' };

export interface InvariantReport {
  oversellCount: number;
  negativeStockRows: number;
  conservationViolations: number;
  activeReservationMismatch: number;
  confirmedReservationMismatch: number;
  ok: boolean;
}

function hashReserveRequest(input: { storeId: string; productId: string; qty: number }): string {
  return createHash('sha256')
    .update(`${input.storeId}|${input.productId}|${input.qty}`, 'utf8')
    .digest('hex');
}

function skuAggregateId(storeId: string, productId: string): string {
  return `${storeId}:${productId}`;
}

export class InventoryRepository {
  constructor(private readonly pool: Pool) {}

  async getStock(storeId: string, productId: string): Promise<InventoryItemRecord | null> {
    const res = await this.pool.query<InventoryItemRecord>(
      `SELECT store_id, product_id, product_name, description, price_paise, currency,
              total_qty, available_qty, reserved_qty, confirmed_qty, is_flash_sale,
              version, reset_epoch, updated_at
         FROM inventory_items
        WHERE store_id = $1 AND product_id = $2`,
      [storeId, productId],
    );
    return res.rows[0] ?? null;
  }

  /**
   * Initializes or updates stock for (store_id, product_id).
   * Rejects reducing total_qty below reserved_qty + confirmed_qty to preserve conservation.
   */
  async upsertStock(input: UpsertStockInput): Promise<InventoryItemRecord> {
    return withTransaction(this.pool, async (client) => {
      const existingRes = await client.query<InventoryItemRecord>(
        `SELECT store_id, product_id, product_name, description, price_paise, currency,
                total_qty, available_qty, reserved_qty, confirmed_qty, is_flash_sale,
                version, reset_epoch, updated_at
           FROM inventory_items
          WHERE store_id = $1 AND product_id = $2
          FOR UPDATE`,
        [input.storeId, input.productId],
      );
      const existing = existingRes.rows[0];
      let saved: InventoryItemRecord;
      let operation: 'SEED' | 'ADJUST';
      let deltaAvailable: number;

      if (!existing) {
        operation = 'SEED';
        deltaAvailable = input.totalQty;
        const ins = await client.query<InventoryItemRecord>(
          `INSERT INTO inventory_items (
             store_id, product_id, product_name, description, price_paise, currency,
             total_qty, available_qty, reserved_qty, confirmed_qty, is_flash_sale,
             version, reset_epoch
           ) VALUES ($1,$2,$3,$4,$5,$6,$7,$7,0,0,$8,1,1)
           RETURNING store_id, product_id, product_name, description, price_paise, currency,
                     total_qty, available_qty, reserved_qty, confirmed_qty, is_flash_sale,
                     version, reset_epoch, updated_at`,
          [
            input.storeId,
            input.productId,
            input.productName ?? input.productId,
            input.description ?? '',
            input.pricePaise ?? 49900,
            input.currency ?? 'INR',
            input.totalQty,
            input.isFlashSale ?? true,
          ],
        );
        saved = ins.rows[0]!;
      } else {
        operation = 'ADJUST';
        const committed = existing.reserved_qty + existing.confirmed_qty;
        if (input.totalQty < committed) {
          throw new Error(
            `Cannot set total_qty (${input.totalQty}) below committed units (${committed})`,
          );
        }
        const nextAvailable = input.totalQty - committed;
        deltaAvailable = nextAvailable - existing.available_qty;
        const upd = await client.query<InventoryItemRecord>(
          `UPDATE inventory_items
              SET product_name = COALESCE($3, product_name),
                  description = COALESCE($4, description),
                  price_paise = COALESCE($5, price_paise),
                  total_qty = $6,
                  available_qty = $7,
                  is_flash_sale = COALESCE($8, is_flash_sale),
                  version = version + 1,
                  updated_at = now()
            WHERE store_id = $1 AND product_id = $2
            RETURNING store_id, product_id, product_name, description, price_paise, currency,
                      total_qty, available_qty, reserved_qty, confirmed_qty, is_flash_sale,
                      version, reset_epoch, updated_at`,
          [
            input.storeId,
            input.productId,
            input.productName ?? null,
            input.description ?? null,
            input.pricePaise ?? null,
            input.totalQty,
            nextAvailable,
            input.isFlashSale ?? null,
          ],
        );
        saved = upd.rows[0]!;
      }

      await client.query(
        `INSERT INTO inventory_ledger (
           store_id, product_id, operation, delta_available, delta_reserved, delta_confirmed,
           resulting_available, resulting_reserved, resulting_confirmed,
           aggregate_version, correlation_id
         ) VALUES ($1,$2,$3,$4,0,0,$5,$6,$7,$8,$9)`,
        [
          saved.store_id,
          saved.product_id,
          operation,
          deltaAvailable,
          saved.available_qty,
          saved.reserved_qty,
          saved.confirmed_qty,
          saved.version,
          input.correlationId,
        ],
      );

      const aggId = skuAggregateId(saved.store_id, saved.product_id);
      await insertOutboxEvent(client, {
        topic: KAFKA_TOPICS.INVENTORY_EVENTS,
        partitionKey: aggId,
        aggregateType: 'inventory_item',
        aggregateId: aggId,
        aggregateVersion: saved.version,
        eventType: 'inventory.product.updated',
        producer: PRODUCER,
        correlationId: input.correlationId,
        traceId: input.traceId ?? null,
        payload: {
          store_id: saved.store_id,
          product_id: saved.product_id,
          product_name: saved.product_name,
          description: saved.description,
          price_paise: saved.price_paise,
          currency: saved.currency.trim(),
          total_qty: saved.total_qty,
          available_qty: saved.available_qty,
          reserved_qty: saved.reserved_qty,
          confirmed_qty: saved.confirmed_qty,
          is_flash_sale: saved.is_flash_sale,
          reset_epoch: saved.reset_epoch,
          reason: input.reason ?? operation,
        },
      });

      return saved;
    });
  }

  /**
   * Deterministic evaluation reset strictly scoped to (store_id, product_id).
   * Bumps aggregate_version and reset_epoch monotonically so stale prior-run events cannot regress Catalog.
   */
  async evalResetStock(input: {
    storeId: string;
    productId: string;
    stock: number;
    correlationId: string;
    traceId?: string | null;
  }): Promise<InventoryItemRecord> {
    return withTransaction(this.pool, async (client) => {
      // Lock item row if present before touching child rows
      const existingRes = await client.query<InventoryItemRecord>(
        `SELECT store_id, product_id, product_name, description, price_paise, currency,
                total_qty, available_qty, reserved_qty, confirmed_qty, is_flash_sale,
                version, reset_epoch, updated_at
           FROM inventory_items
          WHERE store_id = $1 AND product_id = $2
          FOR UPDATE`,
        [input.storeId, input.productId],
      );
      const existing = existingRes.rows[0];

      let saved: InventoryItemRecord;
      if (!existing) {
        const ins = await client.query<InventoryItemRecord>(
          `INSERT INTO inventory_items (
             store_id, product_id, product_name, description, price_paise, currency,
             total_qty, available_qty, reserved_qty, confirmed_qty, is_flash_sale,
             version, reset_epoch
           ) VALUES ($1,$2,$3,'Flash sale evaluation product',49900,'INR',$4,$4,0,0,true,1,1)
           RETURNING store_id, product_id, product_name, description, price_paise, currency,
                     total_qty, available_qty, reserved_qty, confirmed_qty, is_flash_sale,
                     version, reset_epoch, updated_at`,
          [input.storeId, input.productId, `Product ${input.productId}`, input.stock],
        );
        saved = ins.rows[0]!;
      } else {
        // Delete child records strictly for this SKU (cascade clears reservation_idempotency)
        await client.query('DELETE FROM inventory_ledger WHERE store_id = $1 AND product_id = $2', [
          input.storeId,
          input.productId,
        ]);
        await client.query('DELETE FROM reservations WHERE store_id = $1 AND product_id = $2', [
          input.storeId,
          input.productId,
        ]);
        const upd = await client.query<InventoryItemRecord>(
          `UPDATE inventory_items
              SET total_qty = $3,
                  available_qty = $3,
                  reserved_qty = 0,
                  confirmed_qty = 0,
                  version = version + 1,
                  reset_epoch = reset_epoch + 1,
                  updated_at = now()
            WHERE store_id = $1 AND product_id = $2
            RETURNING store_id, product_id, product_name, description, price_paise, currency,
                      total_qty, available_qty, reserved_qty, confirmed_qty, is_flash_sale,
                      version, reset_epoch, updated_at`,
          [input.storeId, input.productId, input.stock],
        );
        saved = upd.rows[0]!;
      }

      await client.query(
        `INSERT INTO inventory_ledger (
           store_id, product_id, operation, delta_available, delta_reserved, delta_confirmed,
           resulting_available, resulting_reserved, resulting_confirmed,
           aggregate_version, correlation_id
         ) VALUES ($1,$2,'RESET',$3,0,0,$4,0,0,$5,$6)`,
        [
          saved.store_id,
          saved.product_id,
          saved.available_qty,
          saved.available_qty,
          saved.version,
          input.correlationId,
        ],
      );

      const aggId = skuAggregateId(saved.store_id, saved.product_id);
      await insertOutboxEvent(client, {
        topic: KAFKA_TOPICS.INVENTORY_EVENTS,
        partitionKey: aggId,
        aggregateType: 'inventory_item',
        aggregateId: aggId,
        aggregateVersion: saved.version,
        eventType: 'inventory.product.updated',
        producer: PRODUCER,
        correlationId: input.correlationId,
        traceId: input.traceId ?? null,
        payload: {
          store_id: saved.store_id,
          product_id: saved.product_id,
          product_name: saved.product_name,
          description: saved.description,
          price_paise: saved.price_paise,
          currency: saved.currency.trim(),
          total_qty: saved.total_qty,
          available_qty: saved.available_qty,
          reserved_qty: saved.reserved_qty,
          confirmed_qty: saved.confirmed_qty,
          is_flash_sale: saved.is_flash_sale,
          reset_epoch: saved.reset_epoch,
          reason: 'EVAL_RESET',
        },
      });

      return saved;
    });
  }

  /**
   * Atomically reserves qty using a conditional SQL UPDATE inside a single PostgreSQL transaction.
   * Optional idempotencyKey serializes concurrent duplicate requests via transaction-scoped advisory lock.
   */
  async reserve(input: ReserveInput): Promise<ReserveOutcome> {
    return withTransaction(this.pool, async (client) => {
      const requestHash = hashReserveRequest(input);

      if (input.idempotencyKey) {
        await client.query('SELECT pg_advisory_xact_lock(hashtext($1))', [
          `res-idem:${input.userId}:${input.idempotencyKey}`,
        ]);
        const existingIdem = await client.query<{
          request_hash: string;
          reservation_id: string;
          expires_at: Date;
        }>(
          `SELECT ri.request_hash, ri.reservation_id, r.expires_at
             FROM reservation_idempotency ri
             JOIN reservations r ON r.id = ri.reservation_id
            WHERE ri.user_id = $1 AND ri.idempotency_key = $2`,
          [input.userId, input.idempotencyKey],
        );
        const found = existingIdem.rows[0];
        if (found) {
          if (found.request_hash !== requestHash) {
            return { ok: false, reason: 'IDEMPOTENCY_CONFLICT' };
          }
          const stock = await client.query<{ available_qty: number; reserved_qty: number }>(
            'SELECT available_qty, reserved_qty FROM inventory_items WHERE store_id = $1 AND product_id = $2',
            [input.storeId, input.productId],
          );
          return {
            ok: true,
            reservationId: found.reservation_id,
            expiresAt: found.expires_at,
            replayed: true,
            availableQty: stock.rows[0]?.available_qty ?? 0,
            reservedQty: stock.rows[0]?.reserved_qty ?? 0,
          };
        }
      }

      // Single atomic conditional update — row-level lock prevents overselling under extreme concurrency
      const upd = await client.query<{
        total_qty: number;
        available_qty: number;
        reserved_qty: number;
        confirmed_qty: number;
        version: string;
        reset_epoch: number;
      }>(
        `UPDATE inventory_items
            SET available_qty = available_qty - $1,
                reserved_qty  = reserved_qty  + $1,
                version       = version + 1,
                updated_at    = now()
          WHERE store_id = $2
            AND product_id = $3
            AND available_qty >= $1
          RETURNING total_qty, available_qty, reserved_qty, confirmed_qty, version, reset_epoch`,
        [input.qty, input.storeId, input.productId],
      );

      const updated = upd.rows[0];
      if (!updated) {
        const existsRes = await client.query(
          'SELECT 1 FROM inventory_items WHERE store_id = $1 AND product_id = $2',
          [input.storeId, input.productId],
        );
        return { ok: false, reason: existsRes.rowCount === 1 ? 'SOLD_OUT' : 'NOT_FOUND' };
      }

      const reservationId = randomUUID();
      const resIns = await client.query<{ expires_at: Date }>(
        `INSERT INTO reservations (
           id, store_id, product_id, user_id, qty, status, expires_at, version, reset_epoch
         ) VALUES (
           $1, $2, $3, $4, $5, 'ACTIVE', now() + ($6 || ' seconds')::interval, 1, $7
         )
         RETURNING expires_at`,
        [
          reservationId,
          input.storeId,
          input.productId,
          input.userId,
          input.qty,
          String(input.ttlSeconds),
          updated.reset_epoch,
        ],
      );
      const expiresAt = resIns.rows[0]!.expires_at;

      if (input.idempotencyKey) {
        await client.query(
          `INSERT INTO reservation_idempotency (
             user_id, idempotency_key, request_hash, reservation_id, expires_at
           ) VALUES ($1, $2, $3, $4, now() + interval '24 hours')`,
          [input.userId, input.idempotencyKey, requestHash, reservationId],
        );
      }

      await client.query(
        `INSERT INTO inventory_ledger (
           store_id, product_id, reservation_id, operation,
           delta_available, delta_reserved, delta_confirmed,
           resulting_available, resulting_reserved, resulting_confirmed,
           aggregate_version, correlation_id
         ) VALUES ($1,$2,$3,'RESERVE',$4,$5,0,$6,$7,$8,$9,$10)`,
        [
          input.storeId,
          input.productId,
          reservationId,
          -input.qty,
          input.qty,
          updated.available_qty,
          updated.reserved_qty,
          updated.confirmed_qty,
          updated.version,
          input.correlationId,
        ],
      );

      const aggId = skuAggregateId(input.storeId, input.productId);
      await insertOutboxEvent(client, {
        topic: KAFKA_TOPICS.INVENTORY_EVENTS,
        partitionKey: aggId,
        aggregateType: 'inventory_item',
        aggregateId: aggId,
        aggregateVersion: updated.version,
        eventType: 'inventory.reservation.created',
        producer: PRODUCER,
        correlationId: input.correlationId,
        traceId: input.traceId ?? null,
        payload: {
          reservation_id: reservationId,
          store_id: input.storeId,
          product_id: input.productId,
          user_id: input.userId,
          qty: input.qty,
          expires_at: expiresAt.toISOString(),
          total_qty: updated.total_qty,
          available_qty: updated.available_qty,
          reserved_qty: updated.reserved_qty,
          confirmed_qty: updated.confirmed_qty,
        },
      });

      return {
        ok: true,
        reservationId,
        expiresAt,
        replayed: false,
        availableQty: updated.available_qty,
        reservedQty: updated.reserved_qty,
      };
    });
  }

  /**
   * Shared exact-once expiry helper. Caller MUST hold a FOR UPDATE lock on the reservation row
   * and have already verified status = 'ACTIVE'.
   */
  private async expireLockedReservation(
    client: PoolClient,
    locked: ReservationRecord,
    detectionMode: 'SWEEPER' | 'LAZY',
    correlationId: string,
    traceId?: string | null,
  ): Promise<ReservationRecord> {
    const resUpd = await client.query<ReservationRecord>(
      `UPDATE reservations
          SET status = 'EXPIRED',
              transition_reason = 'TTL_EXPIRED',
              transitioned_at = now(),
              updated_at = now(),
              version = version + 1
        WHERE id = $1 AND status = 'ACTIVE'
        RETURNING id, store_id, product_id, user_id, qty, status, expires_at, order_id,
                  transition_reason, version, reset_epoch, created_at, transitioned_at`,
      [locked.id],
    );
    const expired = resUpd.rows[0];
    if (!expired) {
      throw new Error(`Reservation ${locked.id} was no longer ACTIVE during expiry`);
    }

    const itemUpd = await client.query<{
      total_qty: number;
      available_qty: number;
      reserved_qty: number;
      confirmed_qty: number;
      version: string;
    }>(
      `UPDATE inventory_items
          SET reserved_qty  = reserved_qty  - $1,
              available_qty = available_qty + $1,
              version       = version + 1,
              updated_at    = now()
        WHERE store_id = $2 AND product_id = $3 AND reserved_qty >= $1
        RETURNING total_qty, available_qty, reserved_qty, confirmed_qty, version`,
      [expired.qty, expired.store_id, expired.product_id],
    );
    const item = itemUpd.rows[0];
    if (!item) {
      throw new Error(`Insufficient reserved_qty while expiring reservation ${expired.id}`);
    }

    await client.query(
      `INSERT INTO inventory_ledger (
         store_id, product_id, reservation_id, operation,
         delta_available, delta_reserved, delta_confirmed,
         resulting_available, resulting_reserved, resulting_confirmed,
         aggregate_version, correlation_id
       ) VALUES ($1,$2,$3,'EXPIRE',$4,$5,0,$6,$7,$8,$9,$10)`,
      [
        expired.store_id,
        expired.product_id,
        expired.id,
        expired.qty,
        -expired.qty,
        item.available_qty,
        item.reserved_qty,
        item.confirmed_qty,
        item.version,
        correlationId,
      ],
    );

    const aggId = skuAggregateId(expired.store_id, expired.product_id);
    await insertOutboxEvent(client, {
      topic: KAFKA_TOPICS.INVENTORY_EVENTS,
      partitionKey: aggId,
      aggregateType: 'inventory_item',
      aggregateId: aggId,
      aggregateVersion: item.version,
      eventType: 'inventory.reservation.expired',
      producer: PRODUCER,
      correlationId,
      traceId: traceId ?? null,
      payload: {
        reservation_id: expired.id,
        order_id: expired.order_id,
        store_id: expired.store_id,
        product_id: expired.product_id,
        qty: expired.qty,
        expired_at: expired.transitioned_at!.toISOString(),
        detection_mode: detectionMode,
        total_qty: item.total_qty,
        available_qty: item.available_qty,
        reserved_qty: item.reserved_qty,
        confirmed_qty: item.confirmed_qty,
      },
    });

    return expired;
  }

  /**
   * Fetches reservation and performs lazy expiration atomically if TTL has elapsed.
   */
  async getReservationWithLazyExpiry(
    reservationId: string,
    correlationId: string,
    traceId?: string | null,
  ): Promise<(ReservationRecord & { price_paise: number; currency: string }) | null> {
    return withTransaction(this.pool, async (client) => {
      const sel = await client.query<
        ReservationRecord & { is_expired: boolean; price_paise: number; currency: string }
      >(
        `SELECT r.id, r.store_id, r.product_id, r.user_id, r.qty, r.status, r.expires_at, r.order_id,
                r.transition_reason, r.version, r.reset_epoch, r.created_at, r.transitioned_at,
                i.price_paise, i.currency,
                (r.status = 'ACTIVE' AND r.expires_at <= now()) AS is_expired
           FROM reservations r
           JOIN inventory_items i
             ON i.store_id = r.store_id AND i.product_id = r.product_id
          WHERE r.id = $1
          FOR UPDATE OF r`,
        [reservationId],
      );
      const row = sel.rows[0];
      if (!row) return null;
      if (row.is_expired) {
        const expired = await this.expireLockedReservation(
          client,
          row,
          'LAZY',
          correlationId,
          traceId,
        );
        return { ...expired, price_paise: row.price_paise, currency: row.currency.trim() };
      }
      const { is_expired: _ignored, ...record } = row;
      return { ...record, currency: record.currency.trim() };
    });
  }

  /**
   * Confirms a reservation once. Locks reservations row FIRST so confirm vs expire always has
   * exactly one valid outcome with zero deadlocks. Lazy expiry commits cleanly before returning EXPIRED.
   */
  async confirmReservation(input: {
    reservationId: string;
    orderId: string;
    correlationId: string;
    traceId?: string | null;
  }): Promise<ConfirmOutcome> {
    return withTransaction(this.pool, async (client) => {
      const sel = await client.query<ReservationRecord & { is_expired: boolean }>(
        `SELECT id, store_id, product_id, user_id, qty, status, expires_at, order_id,
                transition_reason, version, reset_epoch, created_at, transitioned_at,
                (status = 'ACTIVE' AND expires_at <= now()) AS is_expired
           FROM reservations
          WHERE id = $1
          FOR UPDATE`,
        [input.reservationId],
      );
      const locked = sel.rows[0];
      if (!locked) return { ok: false, reason: 'NOT_FOUND' };

      if (locked.status === 'CONFIRMED') {
        if (locked.order_id === input.orderId) {
          const { is_expired: _ignored, ...record } = locked;
          return { ok: true, reservation: record, alreadyConfirmed: true };
        }
        return { ok: false, reason: 'ORDER_MISMATCH' };
      }

      if (locked.status === 'RELEASED') return { ok: false, reason: 'RELEASED' };
      if (locked.status === 'EXPIRED') return { ok: false, reason: 'EXPIRED' };

      if (locked.is_expired) {
        // Commit lazy expiry cleanly (return instead of throw so tx commits!)
        await this.expireLockedReservation(
          client,
          locked,
          'LAZY',
          input.correlationId,
          input.traceId,
        );
        return { ok: false, reason: 'EXPIRED' };
      }

      const resUpd = await client.query<ReservationRecord>(
        `UPDATE reservations
            SET status = 'CONFIRMED',
                order_id = $2,
                transition_reason = 'PAYMENT_CONFIRMED',
                transitioned_at = now(),
                updated_at = now(),
                version = version + 1
          WHERE id = $1 AND status = 'ACTIVE' AND expires_at > now()
          RETURNING id, store_id, product_id, user_id, qty, status, expires_at, order_id,
                    transition_reason, version, reset_epoch, created_at, transitioned_at`,
        [input.reservationId, input.orderId],
      );
      const confirmed = resUpd.rows[0];
      if (!confirmed) {
        return { ok: false, reason: 'EXPIRED' };
      }

      const itemUpd = await client.query<{
        total_qty: number;
        available_qty: number;
        reserved_qty: number;
        confirmed_qty: number;
        version: string;
      }>(
        `UPDATE inventory_items
            SET reserved_qty  = reserved_qty  - $1,
                confirmed_qty = confirmed_qty + $1,
                version       = version + 1,
                updated_at    = now()
          WHERE store_id = $2 AND product_id = $3 AND reserved_qty >= $1
          RETURNING total_qty, available_qty, reserved_qty, confirmed_qty, version`,
        [confirmed.qty, confirmed.store_id, confirmed.product_id],
      );
      const item = itemUpd.rows[0];
      if (!item) {
        throw new Error(`Insufficient reserved_qty while confirming reservation ${confirmed.id}`);
      }

      await client.query(
        `INSERT INTO inventory_ledger (
           store_id, product_id, reservation_id, operation,
           delta_available, delta_reserved, delta_confirmed,
           resulting_available, resulting_reserved, resulting_confirmed,
           aggregate_version, correlation_id
         ) VALUES ($1,$2,$3,'CONFIRM',0,$4,$5,$6,$7,$8,$9,$10)`,
        [
          confirmed.store_id,
          confirmed.product_id,
          confirmed.id,
          -confirmed.qty,
          confirmed.qty,
          item.available_qty,
          item.reserved_qty,
          item.confirmed_qty,
          item.version,
          input.correlationId,
        ],
      );

      const aggId = skuAggregateId(confirmed.store_id, confirmed.product_id);
      await insertOutboxEvent(client, {
        topic: KAFKA_TOPICS.INVENTORY_EVENTS,
        partitionKey: aggId,
        aggregateType: 'inventory_item',
        aggregateId: aggId,
        aggregateVersion: item.version,
        eventType: 'inventory.reservation.confirmed',
        producer: PRODUCER,
        correlationId: input.correlationId,
        traceId: input.traceId ?? null,
        payload: {
          reservation_id: confirmed.id,
          order_id: input.orderId,
          store_id: confirmed.store_id,
          product_id: confirmed.product_id,
          qty: confirmed.qty,
          total_qty: item.total_qty,
          available_qty: item.available_qty,
          reserved_qty: item.reserved_qty,
          confirmed_qty: item.confirmed_qty,
        },
      });

      return { ok: true, reservation: confirmed, alreadyConfirmed: false };
    });
  }

  /**
   * Releases an ACTIVE reservation back to available_qty exactly once.
   */
  async releaseReservation(input: {
    reservationId: string;
    reason: string;
    orderId?: string | null;
    correlationId: string;
    traceId?: string | null;
  }): Promise<ReleaseOutcome> {
    return withTransaction(this.pool, async (client) => {
      const sel = await client.query<ReservationRecord>(
        `SELECT id, store_id, product_id, user_id, qty, status, expires_at, order_id,
                transition_reason, version, reset_epoch, created_at, transitioned_at
           FROM reservations
          WHERE id = $1
          FOR UPDATE`,
        [input.reservationId],
      );
      const locked = sel.rows[0];
      if (!locked) return { ok: false, reason: 'NOT_FOUND' };
      if (locked.status === 'CONFIRMED') return { ok: false, reason: 'CONFIRMED' };
      if (locked.status === 'RELEASED' || locked.status === 'EXPIRED') {
        return { ok: true, reservation: locked, alreadyTerminal: true };
      }

      const resUpd = await client.query<ReservationRecord>(
        `UPDATE reservations
            SET status = 'RELEASED',
                order_id = COALESCE($2, order_id),
                transition_reason = $3,
                transitioned_at = now(),
                updated_at = now(),
                version = version + 1
          WHERE id = $1 AND status = 'ACTIVE'
          RETURNING id, store_id, product_id, user_id, qty, status, expires_at, order_id,
                    transition_reason, version, reset_epoch, created_at, transitioned_at`,
        [input.reservationId, input.orderId ?? null, input.reason],
      );
      const released = resUpd.rows[0]!;

      const itemUpd = await client.query<{
        total_qty: number;
        available_qty: number;
        reserved_qty: number;
        confirmed_qty: number;
        version: string;
      }>(
        `UPDATE inventory_items
            SET reserved_qty  = reserved_qty  - $1,
                available_qty = available_qty + $1,
                version       = version + 1,
                updated_at    = now()
          WHERE store_id = $2 AND product_id = $3 AND reserved_qty >= $1
          RETURNING total_qty, available_qty, reserved_qty, confirmed_qty, version`,
        [released.qty, released.store_id, released.product_id],
      );
      const item = itemUpd.rows[0];
      if (!item) {
        throw new Error(`Insufficient reserved_qty while releasing reservation ${released.id}`);
      }

      await client.query(
        `INSERT INTO inventory_ledger (
           store_id, product_id, reservation_id, operation,
           delta_available, delta_reserved, delta_confirmed,
           resulting_available, resulting_reserved, resulting_confirmed,
           aggregate_version, correlation_id
         ) VALUES ($1,$2,$3,'RELEASE',$4,$5,0,$6,$7,$8,$9,$10)`,
        [
          released.store_id,
          released.product_id,
          released.id,
          released.qty,
          -released.qty,
          item.available_qty,
          item.reserved_qty,
          item.confirmed_qty,
          item.version,
          input.correlationId,
        ],
      );

      const aggId = skuAggregateId(released.store_id, released.product_id);
      await insertOutboxEvent(client, {
        topic: KAFKA_TOPICS.INVENTORY_EVENTS,
        partitionKey: aggId,
        aggregateType: 'inventory_item',
        aggregateId: aggId,
        aggregateVersion: item.version,
        eventType: 'inventory.reservation.released',
        producer: PRODUCER,
        correlationId: input.correlationId,
        traceId: input.traceId ?? null,
        payload: {
          reservation_id: released.id,
          order_id: released.order_id,
          store_id: released.store_id,
          product_id: released.product_id,
          qty: released.qty,
          reason: input.reason,
          total_qty: item.total_qty,
          available_qty: item.available_qty,
          reserved_qty: item.reserved_qty,
          confirmed_qty: item.confirmed_qty,
        },
      });

      return { ok: true, reservation: released, alreadyTerminal: false };
    });
  }

  /**
   * Concurrent-safe expiration sweeper batch.
   * Uses FOR UPDATE SKIP LOCKED and sorts locked rows by (store_id, product_id) to avoid lock cycles.
   */
  async expireBatch(limit = 100, correlationId = `expiry-${randomUUID()}`): Promise<number> {
    return withTransaction(this.pool, async (client) => {
      const due = await client.query<ReservationRecord>(
        `SELECT id, store_id, product_id, user_id, qty, status, expires_at, order_id,
                transition_reason, version, reset_epoch, created_at, transitioned_at
           FROM reservations
          WHERE status = 'ACTIVE'
            AND expires_at <= now()
          ORDER BY expires_at ASC
          LIMIT $1
          FOR UPDATE SKIP LOCKED`,
        [limit],
      );

      if (due.rows.length === 0) return 0;

      // Deterministic SKU lock order prevents deadlocks across concurrent sweepers
      const ordered = [...due.rows].sort((a, b) => {
        const keyA = `${a.store_id}:${a.product_id}:${a.id}`;
        const keyB = `${b.store_id}:${b.product_id}:${b.id}`;
        return keyA.localeCompare(keyB);
      });

      for (const row of ordered) {
        await this.expireLockedReservation(client, row, 'SWEEPER', correlationId);
      }
      return ordered.length;
    });
  }

  /**
   * Executes authoritative SQL invariant checks across inventory_items and reservations.
   */
  async verifyInvariants(): Promise<InvariantReport> {
    const res = await this.pool.query<{
      oversell_count: string;
      negative_rows: string;
      conservation_violations: string;
      active_mismatch: string;
      confirmed_mismatch: string;
    }>(`
      WITH res_agg AS (
        SELECT store_id,
               product_id,
               COALESCE(SUM(qty) FILTER (WHERE status = 'ACTIVE'), 0) AS active_qty,
               COALESCE(SUM(qty) FILTER (WHERE status = 'CONFIRMED'), 0) AS confirmed_sum
          FROM reservations
         GROUP BY store_id, product_id
      )
      SELECT
        COALESCE(SUM(GREATEST(0, i.confirmed_qty + COALESCE(r.active_qty, 0) - i.total_qty)), 0)::text AS oversell_count,
        COUNT(*) FILTER (
          WHERE i.available_qty < 0 OR i.reserved_qty < 0 OR i.confirmed_qty < 0 OR i.total_qty < 0
        )::text AS negative_rows,
        COUNT(*) FILTER (
          WHERE i.available_qty + i.reserved_qty + i.confirmed_qty <> i.total_qty
        )::text AS conservation_violations,
        COUNT(*) FILTER (
          WHERE i.reserved_qty <> COALESCE(r.active_qty, 0)
        )::text AS active_mismatch,
        COUNT(*) FILTER (
          WHERE i.confirmed_qty <> COALESCE(r.confirmed_sum, 0)
        )::text AS confirmed_mismatch
      FROM inventory_items i
      LEFT JOIN res_agg r
        ON r.store_id = i.store_id AND r.product_id = i.product_id;
    `);

    const row = res.rows[0]!;
    const report: InvariantReport = {
      oversellCount: Number(row.oversell_count),
      negativeStockRows: Number(row.negative_rows),
      conservationViolations: Number(row.conservation_violations),
      activeReservationMismatch: Number(row.active_mismatch),
      confirmedReservationMismatch: Number(row.confirmed_mismatch),
      ok: false,
    };
    report.ok =
      report.oversellCount === 0 &&
      report.negativeStockRows === 0 &&
      report.conservationViolations === 0 &&
      report.activeReservationMismatch === 0 &&
      report.confirmedReservationMismatch === 0;
    return report;
  }
}
