import { randomUUID } from 'node:crypto';
import path from 'node:path';
import type { Pool } from 'pg';
import { Test } from '@nestjs/testing';
import type { INestApplication } from '@nestjs/common';
import request from 'supertest';
import { createPgPool, runMigrations, withTransaction } from '@blinkut/database';
import { GlobalHttpExceptionFilter, AppMetrics, createLogger } from '@blinkut/observability';
import { claimProcessedEvent, insertOutboxEvent, publishNextOutboxBatch } from '@blinkut/outbox';
import { InventoryRepository } from '../src/inventory.repository';
import { InventoryBonusService } from '../src/bonus-features';
import { InventoryMetrics } from '../src/inventory.metrics';
import {
  INVENTORY_BONUS,
  INVENTORY_METRICS,
  INVENTORY_REPO,
  INVENTORY_SETTINGS,
  InventoryController,
} from '../src/inventory.controller';

const DB_URL = process.env.TEST_INVENTORY_DATABASE_URL;
const INTERNAL_TOKEN = 'test-internal-service-token-123456';

const describeWithDb = DB_URL ? describe : describe.skip;

describeWithDb('Inventory Service — Real PostgreSQL Correctness & Concurrency', () => {
  let pool: Pool;
  let repo: InventoryRepository;
  let app: INestApplication;
  const migrationsDir = path.resolve(__dirname, '../migrations');

  beforeAll(async () => {
    pool = createPgPool({ connectionString: DB_URL!, max: 25 });
    // Prove migrations apply cleanly from scratch, revert, and re-apply
    await runMigrations(pool, migrationsDir, 'up');
    await runMigrations(pool, migrationsDir, 'down');
    await runMigrations(pool, migrationsDir, 'up');

    repo = new InventoryRepository(pool);
    const metrics = new AppMetrics('inventory-service-test');
    const domainMetrics = new InventoryMetrics(metrics.registry);

    const moduleRef = await Test.createTestingModule({
      controllers: [InventoryController],
      providers: [
        { provide: INVENTORY_REPO, useValue: repo },
        { provide: INVENTORY_BONUS, useValue: new InventoryBonusService(pool, repo) },
        { provide: INVENTORY_METRICS, useValue: domainMetrics },
        {
          provide: INVENTORY_SETTINGS,
          useValue: {
            internalServiceToken: INTERNAL_TOKEN,
            reservationTtlSeconds: 300,
            maxReservationQty: 10,
          },
        },
      ],
    }).compile();

    app = moduleRef.createNestApplication();
    app.useGlobalFilters(new GlobalHttpExceptionFilter(createLogger('test', 'silent')));
    await app.init();
  });

  afterAll(async () => {
    await app?.close();
    await pool?.end();
  });

  beforeEach(async () => {
    await pool.query(
      'TRUNCATE TABLE processed_events, reservation_idempotency, outbox_events, inventory_ledger, reservations, inventory_items RESTART IDENTITY CASCADE',
    );
  });

  async function assertAllInvariants(): Promise<void> {
    const report = await repo.verifyInvariants();
    expect(report).toEqual({
      oversellCount: 0,
      negativeStockRows: 0,
      conservationViolations: 0,
      activeReservationMismatch: 0,
      confirmedReservationMismatch: 0,
      ok: true,
    });
  }

  it('1. Single reservation creates ACTIVE reservation, ledger entry, and outbox event atomically', async () => {
    await repo.upsertStock({
      storeId: 'store-1',
      productId: 'prod-1',
      totalQty: 10,
      correlationId: 'corr-seed',
    });

    const res = await request(app.getHttpServer())
      .post('/api/cart/reserve')
      .set('x-user-id', 'user-1')
      .set('x-correlation-id', 'corr-res-1')
      .send({ store_id: 'store-1', product_id: 'prod-1', qty: 2 });

    expect(res.status).toBe(201);
    expect(typeof res.body.reservation_id).toBe('string');
    expect(typeof res.body.expires_at).toBe('string');

    const item = await repo.getStock('store-1', 'prod-1');
    expect(item?.available_qty).toBe(8);
    expect(item?.reserved_qty).toBe(2);
    expect(item?.confirmed_qty).toBe(0);

    const outboxCount = await pool.query<{ cnt: string }>(
      "SELECT COUNT(*)::text AS cnt FROM outbox_events WHERE event_type = 'inventory.reservation.created'",
    );
    expect(outboxCount.rows[0]?.cnt).toBe('1');
    await assertAllInvariants();
  });

  it('2. Quantity greater than available stock returns 409 SOLD_OUT and leaves stock untouched', async () => {
    await repo.upsertStock({
      storeId: 'store-1',
      productId: 'prod-2',
      totalQty: 3,
      correlationId: 'corr-seed',
    });

    const res = await request(app.getHttpServer())
      .post('/api/cart/reserve')
      .set('x-user-id', 'user-1')
      .send({ store_id: 'store-1', product_id: 'prod-2', qty: 4 });

    expect(res.status).toBe(409);
    const item = await repo.getStock('store-1', 'prod-2');
    expect(item?.available_qty).toBe(3);
    expect(item?.reserved_qty).toBe(0);
    await assertAllInvariants();
  });

  it('3. Sold-out response after exact depletion and invalid qty rejection', async () => {
    await repo.upsertStock({
      storeId: 'store-1',
      productId: 'prod-3',
      totalQty: 1,
      correlationId: 'corr-seed',
    });

    const badQty = await request(app.getHttpServer())
      .post('/api/cart/reserve')
      .set('x-user-id', 'user-1')
      .send({ store_id: 'store-1', product_id: 'prod-3', qty: -5 });
    expect(badQty.status).toBe(400);

    const first = await request(app.getHttpServer())
      .post('/api/cart/reserve')
      .set('x-user-id', 'user-1')
      .send({ store_id: 'store-1', product_id: 'prod-3', qty: 1 });
    expect(first.status).toBe(201);

    const second = await request(app.getHttpServer())
      .post('/api/cart/reserve')
      .set('x-user-id', 'user-2')
      .send({ store_id: 'store-1', product_id: 'prod-3', qty: 1 });
    expect(second.status).toBe(409);
    expect(second.body.error.code).toBe('SOLD_OUT');
    await assertAllInvariants();
  });

  it('4. 100 simultaneous requests against 10 stock units — zero overselling', async () => {
    await repo.upsertStock({
      storeId: 'store-1',
      productId: 'hot-10',
      totalQty: 10,
      correlationId: 'corr-100',
    });

    const results = await Promise.all(
      Array.from({ length: 100 }, (_, i) =>
        repo.reserve({
          storeId: 'store-1',
          productId: 'hot-10',
          userId: `u-${i}`,
          qty: 1,
          ttlSeconds: 300,
          correlationId: `c-${i}`,
        }),
      ),
    );

    const okCount = results.filter((r) => r.ok).length;
    const soldOutCount = results.filter((r) => !r.ok && r.reason === 'SOLD_OUT').length;
    expect(okCount).toBe(10);
    expect(soldOutCount).toBe(90);

    const item = await repo.getStock('store-1', 'hot-10');
    expect(item?.available_qty).toBe(0);
    expect(item?.reserved_qty).toBe(10);
    expect(item?.confirmed_qty).toBe(0);
    await assertAllInvariants();
  });

  it('5. 1,000 simultaneous requests against 100 stock units — zero overselling', async () => {
    await repo.upsertStock({
      storeId: 'store-1',
      productId: 'hot-100',
      totalQty: 100,
      correlationId: 'corr-1000',
    });

    const results = await Promise.all(
      Array.from({ length: 1000 }, (_, i) =>
        repo.reserve({
          storeId: 'store-1',
          productId: 'hot-100',
          userId: `u-${i}`,
          qty: 1,
          ttlSeconds: 300,
          correlationId: `c-${i}`,
        }),
      ),
    );

    const okCount = results.filter((r) => r.ok).length;
    const soldOutCount = results.filter((r) => !r.ok && r.reason === 'SOLD_OUT').length;
    expect(okCount).toBe(100);
    expect(soldOutCount).toBe(900);

    const item = await repo.getStock('store-1', 'hot-100');
    expect(item?.available_qty).toBe(0);
    expect(item?.reserved_qty).toBe(100);
    expect(item?.confirmed_qty).toBe(0);
    await assertAllInvariants();
  });

  it('6. Repeated reservation with same Idempotency-Key returns same ID (and rejects mutated payload)', async () => {
    await repo.upsertStock({
      storeId: 'store-1',
      productId: 'prod-idem',
      totalQty: 5,
      correlationId: 'corr-seed',
    });

    const concurrent = await Promise.all(
      Array.from({ length: 10 }, () =>
        repo.reserve({
          storeId: 'store-1',
          productId: 'prod-idem',
          userId: 'user-idem',
          qty: 1,
          ttlSeconds: 300,
          idempotencyKey: 'same-key-abc',
          correlationId: 'corr-idem',
        }),
      ),
    );

    const ids = new Set(concurrent.map((r) => (r.ok ? r.reservationId : 'ERR')));
    expect(ids.size).toBe(1);
    expect(concurrent.filter((r) => r.ok && !r.replayed).length).toBe(1);
    expect(concurrent.filter((r) => r.ok && r.replayed).length).toBe(9);

    const mutated = await repo.reserve({
      storeId: 'store-1',
      productId: 'prod-idem',
      userId: 'user-idem',
      qty: 2,
      ttlSeconds: 300,
      idempotencyKey: 'same-key-abc',
      correlationId: 'corr-idem-mut',
    });
    expect(mutated).toEqual({ ok: false, reason: 'IDEMPOTENCY_CONFLICT' });

    const item = await repo.getStock('store-1', 'prod-idem');
    expect(item?.available_qty).toBe(4);
    expect(item?.reserved_qty).toBe(1);
    await assertAllInvariants();
  });

  it('7. Expired reservation release via concurrent sweepers releases stock EXACTLY ONCE', async () => {
    await repo.upsertStock({
      storeId: 'store-1',
      productId: 'prod-exp',
      totalQty: 20,
      correlationId: 'corr-seed',
    });

    const reserved = await Promise.all(
      Array.from({ length: 20 }, (_, i) =>
        repo.reserve({
          storeId: 'store-1',
          productId: 'prod-exp',
          userId: `u-${i}`,
          qty: 1,
          ttlSeconds: 300,
          correlationId: `c-${i}`,
        }),
      ),
    );
    expect(reserved.every((r) => r.ok)).toBe(true);

    // Force all reservations past TTL
    await pool.query("UPDATE reservations SET expires_at = now() - interval '5 seconds'");

    const [swept1, swept2, swept3] = await Promise.all([
      repo.expireBatch(100, 'sw-1'),
      repo.expireBatch(100, 'sw-2'),
      repo.expireBatch(100, 'sw-3'),
    ]);
    expect(swept1 + swept2 + swept3).toBe(20);

    // Re-running sweeper is a no-op
    expect(await repo.expireBatch(100, 'sw-4')).toBe(0);

    const item = await repo.getStock('store-1', 'prod-exp');
    expect(item?.available_qty).toBe(20);
    expect(item?.reserved_qty).toBe(0);
    expect(item?.confirmed_qty).toBe(0);

    const expireLedger = await pool.query<{ cnt: string }>(
      "SELECT COUNT(*)::text AS cnt FROM inventory_ledger WHERE operation = 'EXPIRE'",
    );
    expect(expireLedger.rows[0]?.cnt).toBe('20');
    await assertAllInvariants();
  });

  it('8. Confirmation racing against expiration yields EXACTLY ONE valid outcome per reservation', async () => {
    await repo.upsertStock({
      storeId: 'store-1',
      productId: 'prod-race',
      totalQty: 25,
      correlationId: 'corr-seed',
    });

    let confirmedWins = 0;
    let expiredWins = 0;

    for (let i = 0; i < 25; i++) {
      const r = await repo.reserve({
        storeId: 'store-1',
        productId: 'prod-race',
        userId: `u-${i}`,
        qty: 1,
        ttlSeconds: 300,
        correlationId: `c-${i}`,
      });
      if (!r.ok) throw new Error('Expected reservation to succeed');

      // Set slightly expired so confirm's lazy-expiry and sweeper race directly
      await pool.query(
        "UPDATE reservations SET expires_at = now() - interval '1 millisecond' WHERE id = $1",
        [r.reservationId],
      );

      const [confirmRes, sweepRes] = await Promise.all([
        repo.confirmReservation({
          reservationId: r.reservationId,
          orderId: randomUUID(),
          correlationId: `conf-${i}`,
        }),
        repo.expireBatch(100, `sweep-${i}`),
      ]);

      const row = await pool.query<{ status: string }>(
        'SELECT status FROM reservations WHERE id = $1',
        [r.reservationId],
      );
      const finalStatus = row.rows[0]?.status;
      expect(['CONFIRMED', 'EXPIRED']).toContain(finalStatus);
      expect(confirmRes.ok && sweepRes > 0).toBe(false);
      if (finalStatus === 'CONFIRMED') confirmedWins++;
      else expiredWins++;
    }

    expect(confirmedWins + expiredWins).toBe(25);
    const item = await repo.getStock('store-1', 'prod-race');
    expect(item?.confirmed_qty).toBe(confirmedWins);
    expect(item?.available_qty).toBe(expiredWins);
    expect(item?.reserved_qty).toBe(0);
    await assertAllInvariants();
  });

  it('9. Concurrent confirmations & releases never double-confirm or double-release', async () => {
    await repo.upsertStock({
      storeId: 'store-1',
      productId: 'prod-double',
      totalQty: 5,
      correlationId: 'corr-seed',
    });

    const r1 = await repo.reserve({
      storeId: 'store-1',
      productId: 'prod-double',
      userId: 'u-1',
      qty: 2,
      ttlSeconds: 300,
      correlationId: 'c-1',
    });
    const r2 = await repo.reserve({
      storeId: 'store-1',
      productId: 'prod-double',
      userId: 'u-2',
      qty: 2,
      ttlSeconds: 300,
      correlationId: 'c-2',
    });
    if (!r1.ok || !r2.ok) throw new Error('Expected reservations');

    const orderId = randomUUID();
    const confirms = await Promise.all(
      Array.from({ length: 10 }, () =>
        repo.confirmReservation({
          reservationId: r1.reservationId,
          orderId,
          correlationId: 'conf',
        }),
      ),
    );
    expect(confirms.every((c) => c.ok)).toBe(true);
    expect(confirms.filter((c) => c.ok && !c.alreadyConfirmed).length).toBe(1);

    // Different orderId must be rejected
    const wrongOrder = await repo.confirmReservation({
      reservationId: r1.reservationId,
      orderId: randomUUID(),
      correlationId: 'conf-other',
    });
    expect(wrongOrder).toEqual({ ok: false, reason: 'ORDER_MISMATCH' });

    // Trying to release a CONFIRMED reservation must fail
    const badRelease = await repo.releaseReservation({
      reservationId: r1.reservationId,
      reason: 'SHOULD_FAIL',
      correlationId: 'rel-bad',
    });
    expect(badRelease).toEqual({ ok: false, reason: 'CONFIRMED' });

    // Concurrent releases on r2 restore stock ONCE
    const releases = await Promise.all(
      Array.from({ length: 5 }, () =>
        repo.releaseReservation({
          reservationId: r2.reservationId,
          reason: 'PAYMENT_FAILED',
          correlationId: 'rel',
        }),
      ),
    );
    expect(releases.every((r) => r.ok)).toBe(true);
    expect(releases.filter((r) => r.ok && !r.alreadyTerminal).length).toBe(1);

    const item = await repo.getStock('store-1', 'prod-double');
    expect(item?.confirmed_qty).toBe(2);
    expect(item?.available_qty).toBe(3);
    expect(item?.reserved_qty).toBe(0);
    await assertAllInvariants();
  });

  it('10. Database transaction rollback leaves zero partial inventory, ledger, or outbox changes', async () => {
    await repo.upsertStock({
      storeId: 'store-1',
      productId: 'prod-rb',
      totalQty: 5,
      correlationId: 'corr-seed',
    });

    await expect(
      withTransaction(pool, async (client) => {
        await client.query(
          `UPDATE inventory_items
              SET available_qty = available_qty - 2, reserved_qty = reserved_qty + 2, version = version + 1
            WHERE store_id = 'store-1' AND product_id = 'prod-rb' AND available_qty >= 2`,
        );
        await insertOutboxEvent(client, {
          topic: 'inventory.events',
          partitionKey: 'store-1:prod-rb',
          aggregateType: 'inventory_item',
          aggregateId: 'store-1:prod-rb',
          aggregateVersion: 2,
          eventType: 'inventory.reservation.created',
          producer: 'inventory-service',
          correlationId: 'corr-rb',
          payload: { test: true },
        });
        throw new Error('SIMULATED_CRASH_BEFORE_COMMIT');
      }),
    ).rejects.toThrow('SIMULATED_CRASH_BEFORE_COMMIT');

    const item = await repo.getStock('store-1', 'prod-rb');
    expect(item?.available_qty).toBe(5);
    expect(item?.reserved_qty).toBe(0);
    expect(item?.version).toBe('1');
    const outbox = await pool.query<{ cnt: string }>(
      'SELECT COUNT(*)::text AS cnt FROM outbox_events',
    );
    expect(outbox.rows[0]?.cnt).toBe('1'); // only the seed event
    await assertAllInvariants();
  });

  it('11. Duplicate event processing (Inbox) and concurrent ordered outbox publishing', async () => {
    const eventId = randomUUID();
    const claims = await Promise.all(
      Array.from({ length: 10 }, () =>
        withTransaction(pool, (client) =>
          claimProcessedEvent(client, {
            eventId,
            consumerGroup: 'test-group',
            topic: 'inventory.events',
            partitionId: 0,
            offset: 42,
          }),
        ),
      ),
    );
    expect(claims.filter(Boolean).length).toBe(1);
    expect(claims.filter((c) => !c).length).toBe(9);

    // Emit 15 sequential updates for the same SKU and drain with 3 concurrent publishers
    await repo.upsertStock({
      storeId: 'store-1',
      productId: 'prod-ord',
      totalQty: 50,
      correlationId: 'corr-seed',
    });
    for (let i = 0; i < 15; i++) {
      await repo.reserve({
        storeId: 'store-1',
        productId: 'prod-ord',
        userId: `u-${i}`,
        qty: 1,
        ttlSeconds: 300,
        correlationId: `ord-${i}`,
      });
    }

    const publishedVersions: number[] = [];
    for (let round = 0; round < 20; round++) {
      const results = await Promise.all([
        publishNextOutboxBatch(pool, async (_row, env) => {
          publishedVersions.push(env.aggregate_version);
        }),
        publishNextOutboxBatch(pool, async (_row, env) => {
          publishedVersions.push(env.aggregate_version);
        }),
        publishNextOutboxBatch(pool, async (_row, env) => {
          publishedVersions.push(env.aggregate_version);
        }),
      ]);
      if (results.every((r) => r.published === 0)) break;
    }

    // Must be strictly ascending 1..16 with zero out-of-order deliveries
    expect(publishedVersions).toEqual(Array.from({ length: 16 }, (_, idx) => idx + 1));
    await assertAllInvariants();
  });

  it('12. Eval reset bumps aggregate_version monotonically and preserves invariants', async () => {
    const first = await repo.evalResetStock({
      storeId: 'store-eval',
      productId: 'sku-eval',
      stock: 5,
      correlationId: 'eval-1',
    });
    await repo.reserve({
      storeId: 'store-eval',
      productId: 'sku-eval',
      userId: 'u-1',
      qty: 3,
      ttlSeconds: 300,
      correlationId: 'res-1',
    });
    const second = await repo.evalResetStock({
      storeId: 'store-eval',
      productId: 'sku-eval',
      stock: 10,
      correlationId: 'eval-2',
    });
    expect(Number(second.version)).toBeGreaterThan(Number(first.version));
    expect(second.reset_epoch).toBe(2);
    expect(second.available_qty).toBe(10);
    expect(second.reserved_qty).toBe(0);
    expect(second.confirmed_qty).toBe(0);
    await assertAllInvariants();
  });
});
