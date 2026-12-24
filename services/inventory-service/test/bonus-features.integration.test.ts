import { randomUUID } from 'node:crypto';
import path from 'node:path';
import type { Pool } from 'pg';
import { createPgPool, runMigrations } from '@blinkut/database';
import { InventoryRepository } from '../src/inventory.repository';
import { InventoryBonusService } from '../src/bonus-features';

const DB_URL = process.env.TEST_INVENTORY_DATABASE_URL;
const describeWithDb = DB_URL ? describe : describe.skip;

describeWithDb(
  'Bonus 1 & Bonus 2 — Nearest-Store Fulfilment & Sales-Velocity Restock Suggestions',
  () => {
    let pool: Pool;
    let repo: InventoryRepository;
    let bonus: InventoryBonusService;

    beforeAll(async () => {
      pool = createPgPool({ connectionString: DB_URL!, max: 10 });
      await runMigrations(pool, path.resolve(__dirname, '../migrations'), 'up');
      repo = new InventoryRepository(pool);
      bonus = new InventoryBonusService(pool, repo);
    });

    afterAll(async () => {
      await pool?.end();
    });

    beforeEach(async () => {
      await pool.query(
        'TRUNCATE TABLE processed_events, reservation_idempotency, outbox_events, inventory_ledger, reservations, inventory_items RESTART IDENTITY CASCADE',
      );
      await bonus.upsertStoreLocation({
        storeId: 'store-near',
        storeName: 'Near Store',
        latitude: 12.9716,
        longitude: 77.6412,
      });
      await bonus.upsertStoreLocation({
        storeId: 'store-mid',
        storeName: 'Mid Store',
        latitude: 12.9352,
        longitude: 77.6245,
      });
      await bonus.upsertStoreLocation({
        storeId: 'store-far',
        storeName: 'Far Store',
        latitude: 12.9698,
        longitude: 77.7499,
      });
    });

    it('Bonus 1: ranks stores by Haversine distance and falls back cleanly when nearest store is sold out', async () => {
      // Customer right next to store-near
      await repo.upsertStock({
        storeId: 'store-near',
        productId: 'milk-1l',
        totalQty: 0,
        correlationId: 's1',
      });
      await repo.upsertStock({
        storeId: 'store-mid',
        productId: 'milk-1l',
        totalQty: 2,
        correlationId: 's2',
      });
      await repo.upsertStock({
        storeId: 'store-far',
        productId: 'milk-1l',
        totalQty: 5,
        correlationId: 's3',
      });

      const candidates = await bonus.findNearestStoresWithStock({
        productId: 'milk-1l',
        latitude: 12.972,
        longitude: 77.642,
        qty: 1,
      });
      expect(candidates.map((c) => c.store_id)).toEqual(['store-mid', 'store-far']);
      expect(candidates[0]!.distance_km).toBeLessThan(candidates[1]!.distance_km);

      // Reserve falls back from sold-out store-near -> store-mid
      const r1 = await bonus.reserveFromNearestStore({
        productId: 'milk-1l',
        latitude: 12.972,
        longitude: 77.642,
        qty: 2,
        userId: 'u-1',
        ttlSeconds: 300,
        correlationId: 'n-1',
      });
      expect(r1.ok).toBe(true);
      if (!r1.ok) return;
      expect(r1.storeId).toBe('store-mid');

      // store-mid is now depleted -> next nearest reserve automatically uses store-far
      const r2 = await bonus.reserveFromNearestStore({
        productId: 'milk-1l',
        latitude: 12.972,
        longitude: 77.642,
        qty: 1,
        userId: 'u-2',
        ttlSeconds: 300,
        correlationId: 'n-2',
      });
      expect(r2.ok).toBe(true);
      if (!r2.ok) return;
      expect(r2.storeId).toBe('store-far');

      // Oversell invariant remains 0
      expect((await repo.verifyInvariants()).ok).toBe(true);

      // Requesting more than any remaining store has returns SOLD_OUT
      const tooMany = await bonus.reserveFromNearestStore({
        productId: 'milk-1l',
        latitude: 12.972,
        longitude: 77.642,
        qty: 5,
        userId: 'u-3',
        ttlSeconds: 300,
        correlationId: 'n-3',
      });
      expect(tooMany.ok).toBe(false);
    });

    it('Bonus 2: computes real sales velocity, stockout ETA, restock qty, and urgency sorting', async () => {
      await repo.upsertStock({
        storeId: 'store-near',
        productId: 'hot-sku',
        totalQty: 10,
        correlationId: 'v0',
      });
      await repo.upsertStock({
        storeId: 'store-far',
        productId: 'cold-sku',
        totalQty: 100,
        correlationId: 'v1',
      });

      // Confirm 8 units sold on hot-sku inside 60-minute window -> 8 units/hr, 2 left -> 0.25h ETA -> CRITICAL!
      for (let i = 0; i < 8; i++) {
        const r = await repo.reserve({
          storeId: 'store-near',
          productId: 'hot-sku',
          userId: `u-${i}`,
          qty: 1,
          ttlSeconds: 300,
          correlationId: `c-${i}`,
        });
        if (!r.ok) throw new Error('expected reserve ok');
        await repo.confirmReservation({
          reservationId: r.reservationId,
          orderId: randomUUID(),
          correlationId: `cf-${i}`,
        });
      }

      const suggestions = await bonus.getRestockSuggestions({
        windowMinutes: 60,
        leadTimeHours: 2,
        targetCoverHours: 6,
      });
      expect(suggestions).toHaveLength(2);
      expect(suggestions[0]?.product_id).toBe('hot-sku');
      expect(suggestions[0]?.urgency).toBe('CRITICAL');
      expect(suggestions[0]?.confirmed_units_in_window).toBe(8);
      expect(suggestions[0]?.velocity_per_hour).toBe(8);
      expect(suggestions[0]?.estimated_hours_until_stockout).toBe(0.25);
      // 8/hr * 6h cover - 2 available = 46 units recommended
      expect(suggestions[0]?.recommended_restock_qty).toBe(46);

      expect(suggestions[1]?.product_id).toBe('cold-sku');
      expect(suggestions[1]?.urgency).toBe('LOW');
      expect(suggestions[1]?.recommended_restock_qty).toBe(0);
    });
  },
);
