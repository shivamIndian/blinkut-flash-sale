import type { Pool } from 'pg';
import type { EventEnvelope } from '@blinkut/contracts';
import { withTransaction } from '@blinkut/database';
import { claimProcessedEvent } from '@blinkut/outbox';
import { SequenceGapError, type ConsumedRecordMeta } from '@blinkut/messaging';

export interface CatalogProductDto {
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
  is_sold_out: boolean;
  is_flash_sale: boolean;
  aggregate_version: number;
  updated_at: string;
}

interface CatalogProductRow {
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
  is_sold_out: boolean;
  is_flash_sale: boolean;
  aggregate_version: string;
  last_event_at: Date;
  updated_at: Date;
}

export interface InventoryEventPayload {
  store_id: string;
  product_id: string;
  product_name?: string;
  description?: string;
  price_paise?: number;
  currency?: string;
  total_qty: number;
  available_qty: number;
  reserved_qty: number;
  confirmed_qty: number;
  is_flash_sale?: boolean;
  reset_epoch?: number;
  reason?: string;
}

export interface ApplyProjectionResult {
  applied: boolean;
  duplicate: boolean;
  stale: boolean;
  storeId?: string;
}

export class CatalogRepository {
  constructor(
    private readonly pool: Pool,
    private readonly strictSequence: boolean = true,
  ) {}

  /**
   * Projects an ordered inventory.events message into catalog_db atomically with Inbox tracking.
   * - Duplicate event_id -> safe no-op.
   * - Stale aggregate_version <= current -> safe no-op (never regresses read model).
   * - Sequence gap aggregate_version > current + 1 (when strictSequence=true and not EVAL_RESET)
   *   -> throws SequenceGapError so the tx rolls back (event NOT marked processed) for retry/DLQ!
   */
  async applyInventoryEvent(
    envelope: EventEnvelope,
    meta: ConsumedRecordMeta,
    consumerGroup = 'catalog-projector',
  ): Promise<ApplyProjectionResult> {
    const payload = envelope.payload as unknown as InventoryEventPayload;
    if (!payload.store_id || !payload.product_id) {
      throw new Error(`Missing store_id or product_id in event ${envelope.event_id}`);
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
        return { applied: false, duplicate: true, stale: false };
      }

      const existingRes = await client.query<{ aggregate_version: string }>(
        `SELECT aggregate_version FROM catalog_products
          WHERE store_id = $1 AND product_id = $2
          FOR UPDATE`,
        [payload.store_id, payload.product_id],
      );
      const currentVersion = existingRes.rows[0]
        ? Number(existingRes.rows[0].aggregate_version)
        : 0;
      const incomingVersion = envelope.aggregate_version;

      if (incomingVersion <= currentVersion) {
        await client.query(
          `INSERT INTO projection_checkpoints (consumer_group, topic, partition_id, last_offset, last_event_at, updated_at)
           VALUES ($1,$2,$3,$4,$5,now())
           ON CONFLICT (consumer_group, topic, partition_id) DO UPDATE
             SET last_offset = GREATEST(projection_checkpoints.last_offset, EXCLUDED.last_offset),
                 last_event_at = GREATEST(projection_checkpoints.last_event_at, EXCLUDED.last_event_at),
                 updated_at = now()`,
          [consumerGroup, meta.topic, meta.partition, String(meta.offset), envelope.occurred_at],
        );
        return { applied: false, duplicate: false, stale: true, storeId: payload.store_id };
      }

      const isBaselineReset =
        envelope.event_type === 'inventory.product.updated' &&
        (payload.reason === 'EVAL_RESET' || payload.reason === 'SEED');

      if (
        this.strictSequence &&
        currentVersion > 0 &&
        !isBaselineReset &&
        incomingVersion > currentVersion + 1
      ) {
        // Throws inside withTransaction -> rolls back processed_events claim so retry can succeed once missing event arrives!
        throw new SequenceGapError(envelope.aggregate_id, currentVersion + 1, incomingVersion);
      }

      await client.query(
        `INSERT INTO catalog_stores (store_id, store_name, is_active, updated_at)
         VALUES ($1, $2, true, now())
         ON CONFLICT (store_id) DO NOTHING`,
        [payload.store_id, `Blinkut Dark Store ${payload.store_id}`],
      );

      await client.query(
        `INSERT INTO catalog_products (
           store_id, product_id, product_name, description, price_paise, currency,
           total_qty, available_qty, reserved_qty, confirmed_qty, is_flash_sale,
           aggregate_version, last_event_id, last_event_at, updated_at
         ) VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,$12,$13,$14,now())
         ON CONFLICT (store_id, product_id) DO UPDATE
           SET product_name      = COALESCE($15, catalog_products.product_name),
               description       = COALESCE($16, catalog_products.description),
               price_paise       = COALESCE($17, catalog_products.price_paise),
               currency          = COALESCE($18, catalog_products.currency),
               total_qty         = EXCLUDED.total_qty,
               available_qty     = EXCLUDED.available_qty,
               reserved_qty      = EXCLUDED.reserved_qty,
               confirmed_qty     = EXCLUDED.confirmed_qty,
               is_flash_sale     = COALESCE($19, catalog_products.is_flash_sale),
               aggregate_version = EXCLUDED.aggregate_version,
               last_event_id     = EXCLUDED.last_event_id,
               last_event_at     = EXCLUDED.last_event_at,
               updated_at        = now()
           WHERE EXCLUDED.aggregate_version > catalog_products.aggregate_version`,
        [
          payload.store_id,
          payload.product_id,
          payload.product_name ?? payload.product_id,
          payload.description ?? '',
          payload.price_paise ?? 49900,
          payload.currency ?? 'INR',
          payload.total_qty,
          payload.available_qty,
          payload.reserved_qty,
          payload.confirmed_qty,
          payload.is_flash_sale ?? true,
          String(incomingVersion),
          envelope.event_id,
          envelope.occurred_at,
          payload.product_name ?? null,
          payload.description ?? null,
          payload.price_paise ?? null,
          payload.currency ?? null,
          payload.is_flash_sale ?? null,
        ],
      );

      await client.query(
        `INSERT INTO projection_checkpoints (consumer_group, topic, partition_id, last_offset, last_event_at, updated_at)
         VALUES ($1,$2,$3,$4,$5,now())
         ON CONFLICT (consumer_group, topic, partition_id) DO UPDATE
           SET last_offset = GREATEST(projection_checkpoints.last_offset, EXCLUDED.last_offset),
               last_event_at = GREATEST(projection_checkpoints.last_event_at, EXCLUDED.last_event_at),
               updated_at = now()`,
        [consumerGroup, meta.topic, meta.partition, String(meta.offset), envelope.occurred_at],
      );

      return { applied: true, duplicate: false, stale: false, storeId: payload.store_id };
    });
  }

  async getStoreProducts(
    storeId: string,
  ): Promise<{ products: CatalogProductDto[]; maxStaleMs: number } | null> {
    const storeRes = await this.pool.query('SELECT 1 FROM catalog_stores WHERE store_id = $1', [
      storeId,
    ]);
    if (storeRes.rowCount === 0) return null;

    const res = await this.pool.query<CatalogProductRow>(
      `SELECT store_id, product_id, product_name, description, price_paise, currency,
              total_qty, available_qty, reserved_qty, confirmed_qty, is_sold_out,
              is_flash_sale, aggregate_version, last_event_at, updated_at
         FROM catalog_products
        WHERE store_id = $1
        ORDER BY is_flash_sale DESC, product_id ASC`,
      [storeId],
    );

    const now = Date.now();
    let maxStaleMs = 0;
    const products: CatalogProductDto[] = res.rows.map((r) => {
      const stale = Math.max(0, now - r.last_event_at.getTime());
      if (stale > maxStaleMs) maxStaleMs = stale;
      return {
        store_id: r.store_id,
        product_id: r.product_id,
        product_name: r.product_name,
        description: r.description,
        price_paise: r.price_paise,
        currency: r.currency.trim(),
        total_qty: r.total_qty,
        available_qty: r.available_qty,
        reserved_qty: r.reserved_qty,
        confirmed_qty: r.confirmed_qty,
        is_sold_out: r.is_sold_out,
        is_flash_sale: r.is_flash_sale,
        aggregate_version: Number(r.aggregate_version),
        updated_at: r.updated_at.toISOString(),
      };
    });

    return { products, maxStaleMs };
  }

  /**
   * Rebuilds the entire catalog read model deterministically from an ordered event stream.
   */
  async rebuildFromEvents(
    events: EventEnvelope[],
  ): Promise<{ replayed: number; stores: string[] }> {
    await withTransaction(this.pool, async (client) => {
      await client.query(
        'TRUNCATE TABLE projection_checkpoints, processed_events, catalog_products, catalog_stores',
      );
    });

    const sorted = [...events].sort((a, b) => {
      if (a.aggregate_id !== b.aggregate_id) return a.aggregate_id.localeCompare(b.aggregate_id);
      return a.aggregate_version - b.aggregate_version;
    });

    const stores = new Set<string>();
    let offset = 0;
    for (const env of sorted) {
      const res = await this.applyInventoryEvent(env, {
        topic: 'inventory.events',
        partition: 0,
        offset: String(offset++),
        key: env.aggregate_id,
      });
      if (res.storeId) stores.add(res.storeId);
    }
    return { replayed: sorted.length, stores: [...stores] };
  }
}
