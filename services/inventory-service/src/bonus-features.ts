import type { Pool } from 'pg';
import type { InventoryRepository, ReserveOutcome } from './inventory.repository';

export interface StoreLocationRecord {
  store_id: string;
  store_name: string;
  latitude: number;
  longitude: number;
  is_active: boolean;
}

export interface NearestStoreCandidate {
  store_id: string;
  store_name: string;
  latitude: number;
  longitude: number;
  distance_km: number;
  available_qty: number;
  reserved_qty: number;
  price_paise: number;
  currency: string;
}

export interface RestockSuggestion {
  store_id: string;
  product_id: string;
  product_name: string;
  total_qty: number;
  available_qty: number;
  reserved_qty: number;
  confirmed_qty: number;
  window_minutes: number;
  confirmed_units_in_window: number;
  reserved_units_in_window: number;
  velocity_per_hour: number;
  estimated_hours_until_stockout: number | null;
  recommended_restock_qty: number;
  urgency: 'CRITICAL' | 'HIGH' | 'MEDIUM' | 'LOW';
}

export class InventoryBonusService {
  constructor(
    private readonly pool: Pool,
    private readonly repo: InventoryRepository,
  ) {}

  async upsertStoreLocation(input: {
    storeId: string;
    storeName: string;
    latitude: number;
    longitude: number;
    isActive?: boolean;
  }): Promise<StoreLocationRecord> {
    const res = await this.pool.query<StoreLocationRecord>(
      `INSERT INTO store_locations (store_id, store_name, latitude, longitude, is_active, updated_at)
       VALUES ($1, $2, $3, $4, $5, now())
       ON CONFLICT (store_id) DO UPDATE
         SET store_name = EXCLUDED.store_name,
             latitude   = EXCLUDED.latitude,
             longitude  = EXCLUDED.longitude,
             is_active  = EXCLUDED.is_active,
             updated_at = now()
       RETURNING store_id, store_name, latitude, longitude, is_active`,
      [input.storeId, input.storeName, input.latitude, input.longitude, input.isActive ?? true],
    );
    return res.rows[0]!;
  }

  /**
   * Finds nearest active dark stores with available_qty >= qty using exact Haversine distance
   * (works on standard PostgreSQL without requiring PostGIS).
   */
  async findNearestStoresWithStock(input: {
    productId: string;
    latitude: number;
    longitude: number;
    qty: number;
    maxDistanceKm?: number;
    limit?: number;
  }): Promise<NearestStoreCandidate[]> {
    const maxDist = input.maxDistanceKm ?? 50;
    const limit = input.limit ?? 10;

    const res = await this.pool.query<NearestStoreCandidate>(
      `WITH ranked AS (
         SELECT
           s.store_id,
           s.store_name,
           s.latitude,
           s.longitude,
           i.available_qty,
           i.reserved_qty,
           i.price_paise,
           TRIM(i.currency) AS currency,
           (
             6371.0 * 2.0 * ASIN(
               SQRT(
                 LEAST(1.0,
                   POWER(SIN(RADIANS(s.latitude - $2) / 2.0), 2) +
                   COS(RADIANS($2)) * COS(RADIANS(s.latitude)) *
                   POWER(SIN(RADIANS(s.longitude - $3) / 2.0), 2)
                 )
               )
             )
           ) AS distance_km
         FROM store_locations s
         JOIN inventory_items i
           ON i.store_id = s.store_id
         WHERE s.is_active = true
           AND i.product_id = $1
           AND i.available_qty >= $4
       )
       SELECT store_id, store_name, latitude, longitude,
              ROUND(distance_km::numeric, 3)::double precision AS distance_km,
              available_qty, reserved_qty, price_paise, currency
         FROM ranked
        WHERE distance_km <= $5
        ORDER BY distance_km ASC, available_qty DESC
        LIMIT $6`,
      [input.productId, input.latitude, input.longitude, input.qty, maxDist, limit],
    );
    return res.rows;
  }

  /**
   * Reserves stock from the nearest dark store that has available_qty >= qty.
   * Uses atomic InventoryRepository.reserve() per candidate so if store #1 sells out in a race,
   * it safely falls back to store #2 with ZERO overselling.
   */
  async reserveFromNearestStore(input: {
    productId: string;
    latitude: number;
    longitude: number;
    qty: number;
    userId: string;
    ttlSeconds: number;
    idempotencyKey?: string;
    maxDistanceKm?: number;
    correlationId: string;
    traceId?: string | null;
  }): Promise<
    | (Extract<ReserveOutcome, { ok: true }> & {
        storeId: string;
        storeName: string;
        distanceKm: number;
        attemptedStores: number;
      })
    | { ok: false; reason: 'SOLD_OUT' | 'IDEMPOTENCY_CONFLICT'; attemptedStores: number }
  > {
    const candidates = await this.findNearestStoresWithStock({
      productId: input.productId,
      latitude: input.latitude,
      longitude: input.longitude,
      qty: input.qty,
      maxDistanceKm: input.maxDistanceKm,
      limit: 20,
    });

    if (candidates.length === 0) {
      return { ok: false, reason: 'SOLD_OUT', attemptedStores: 0 };
    }

    let attempted = 0;
    for (const candidate of candidates) {
      attempted++;
      const outcome = await this.repo.reserve({
        storeId: candidate.store_id,
        productId: input.productId,
        userId: input.userId,
        qty: input.qty,
        ttlSeconds: input.ttlSeconds,
        idempotencyKey: input.idempotencyKey,
        correlationId: input.correlationId,
        traceId: input.traceId,
      });
      if (outcome.ok) {
        return {
          ...outcome,
          storeId: candidate.store_id,
          storeName: candidate.store_name,
          distanceKm: candidate.distance_km,
          attemptedStores: attempted,
        };
      }
      if (outcome.reason === 'IDEMPOTENCY_CONFLICT') {
        return { ok: false, reason: 'IDEMPOTENCY_CONFLICT', attemptedStores: attempted };
      }
      // Candidate sold out concurrently -> transparently fall back to next nearest store
    }

    return { ok: false, reason: 'SOLD_OUT', attemptedStores: attempted };
  }

  /**
   * Computes actionable restock suggestions from real sales/reservation velocity
   * stored in the append-only inventory_ledger table.
   */
  async getRestockSuggestions(input: {
    storeId?: string;
    windowMinutes?: number;
    leadTimeHours?: number;
    targetCoverHours?: number;
  }): Promise<RestockSuggestion[]> {
    const windowMinutes = Math.max(1, input.windowMinutes ?? 60);
    const leadTimeHours = Math.max(0.25, input.leadTimeHours ?? 2);
    const targetCoverHours = Math.max(leadTimeHours, input.targetCoverHours ?? 6);
    const windowHours = windowMinutes / 60;

    const params: unknown[] = [String(windowMinutes)];
    let storeFilter = '';
    if (input.storeId) {
      params.push(input.storeId);
      storeFilter = `WHERE i.store_id = $2`;
    }

    const res = await this.pool.query<{
      store_id: string;
      product_id: string;
      product_name: string;
      total_qty: number;
      available_qty: number;
      reserved_qty: number;
      confirmed_qty: number;
      confirmed_in_window: string;
      reserved_in_window: string;
    }>(
      `WITH velocity AS (
         SELECT
           store_id,
           product_id,
           COALESCE(SUM(delta_confirmed) FILTER (WHERE operation = 'CONFIRM'), 0) AS confirmed_in_window,
           COALESCE(SUM(delta_reserved) FILTER (WHERE operation = 'RESERVE'), 0)  AS reserved_in_window
         FROM inventory_ledger
         WHERE created_at >= now() - ($1 || ' minutes')::interval
         GROUP BY store_id, product_id
       )
       SELECT
         i.store_id,
         i.product_id,
         i.product_name,
         i.total_qty,
         i.available_qty,
         i.reserved_qty,
         i.confirmed_qty,
         COALESCE(v.confirmed_in_window, 0)::text AS confirmed_in_window,
         COALESCE(v.reserved_in_window, 0)::text  AS reserved_in_window
       FROM inventory_items i
       LEFT JOIN velocity v
         ON v.store_id = i.store_id AND v.product_id = i.product_id
       ${storeFilter}`,
      params,
    );

    const rank: Record<RestockSuggestion['urgency'], number> = {
      CRITICAL: 0,
      HIGH: 1,
      MEDIUM: 2,
      LOW: 3,
    };

    return res.rows
      .map((row): RestockSuggestion => {
        const confirmedInWindow = Number(row.confirmed_in_window);
        const reservedInWindow = Number(row.reserved_in_window);
        // Primary velocity from confirmed sales; if none confirmed yet, reflect active demand velocity
        const effectiveUnits = confirmedInWindow > 0 ? confirmedInWindow : reservedInWindow;
        const velocityPerHour = Number((effectiveUnits / windowHours).toFixed(2));
        const hoursUntilStockout =
          velocityPerHour > 0 ? Number((row.available_qty / velocityPerHour).toFixed(2)) : null;

        let recommendedRestockQty = 0;
        let urgency: RestockSuggestion['urgency'] = 'LOW';

        if (row.available_qty === 0) {
          urgency = 'CRITICAL';
          recommendedRestockQty =
            velocityPerHour > 0
              ? Math.ceil(velocityPerHour * targetCoverHours)
              : Math.max(10, row.total_qty);
        } else if (hoursUntilStockout !== null && hoursUntilStockout <= 1) {
          urgency = 'CRITICAL';
          recommendedRestockQty = Math.max(
            0,
            Math.ceil(velocityPerHour * targetCoverHours - row.available_qty),
          );
        } else if (hoursUntilStockout !== null && hoursUntilStockout <= leadTimeHours) {
          urgency = 'HIGH';
          recommendedRestockQty = Math.max(
            0,
            Math.ceil(velocityPerHour * targetCoverHours - row.available_qty),
          );
        } else if (hoursUntilStockout !== null && hoursUntilStockout <= targetCoverHours) {
          urgency = 'MEDIUM';
          recommendedRestockQty = Math.max(
            0,
            Math.ceil(velocityPerHour * targetCoverHours - row.available_qty),
          );
        }

        return {
          store_id: row.store_id,
          product_id: row.product_id,
          product_name: row.product_name,
          total_qty: row.total_qty,
          available_qty: row.available_qty,
          reserved_qty: row.reserved_qty,
          confirmed_qty: row.confirmed_qty,
          window_minutes: windowMinutes,
          confirmed_units_in_window: confirmedInWindow,
          reserved_units_in_window: reservedInWindow,
          velocity_per_hour: velocityPerHour,
          estimated_hours_until_stockout: hoursUntilStockout,
          recommended_restock_qty: recommendedRestockQty,
          urgency,
        };
      })
      .sort((a, b) => {
        if (rank[a.urgency] !== rank[b.urgency]) return rank[a.urgency] - rank[b.urgency];
        const ha = a.estimated_hours_until_stockout ?? Number.POSITIVE_INFINITY;
        const hb = b.estimated_hours_until_stockout ?? Number.POSITIVE_INFINITY;
        return ha - hb;
      });
  }
}
