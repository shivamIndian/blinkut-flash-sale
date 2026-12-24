import { randomUUID } from 'node:crypto';
import path from 'node:path';
import type { Pool } from 'pg';
import { createPgPool, runMigrations } from '@blinkut/database';
import type { EventEnvelope } from '@blinkut/contracts';
import { publishNextOutboxBatch } from '@blinkut/outbox';
import {
  MessagingMetrics,
  SequenceGapError,
  processMessageWithRetryAndDlq,
  type DlqEnvelope,
} from '@blinkut/messaging';
import { AppMetrics, createLogger } from '@blinkut/observability';
import { InventoryRepository } from '../../inventory-service/src/inventory.repository';
import { NotificationRepository } from '../../notification-worker/src/notification.repository';
import { CatalogRepository } from '../src/catalog.repository';
import { CatalogCache, CatalogCacheMetrics, type CacheClient } from '../src/catalog.cache';

const INV_DB = process.env.TEST_INVENTORY_DATABASE_URL;
const CAT_DB = process.env.TEST_CATALOG_DATABASE_URL;
const NOT_DB = process.env.TEST_NOTIFICATION_DATABASE_URL;

const describeWithDbs = INV_DB && CAT_DB && NOT_DB ? describe : describe.skip;

class InMemoryRedisMock implements CacheClient {
  public readonly store = new Map<string, string>();
  public failNext = false;

  async get(key: string): Promise<string | null> {
    if (this.failNext) throw new Error('REDIS_DOWN');
    return this.store.get(key) ?? null;
  }
  async set(key: string, value: string): Promise<'OK'> {
    if (this.failNext) throw new Error('REDIS_DOWN');
    this.store.set(key, value);
    return 'OK';
  }
  async del(key: string): Promise<number> {
    if (this.failNext) throw new Error('REDIS_DOWN');
    return this.store.delete(key) ? 1 : 0;
  }
}

describeWithDbs(
  'Stage 6 — Event-Driven Backbone (Real PostgreSQL 18: inventory/catalog/notification)',
  () => {
    let invPool: Pool;
    let catPool: Pool;
    let notPool: Pool;

    let invRepo: InventoryRepository;
    let catRepo: CatalogRepository;
    let notRepo: NotificationRepository;

    beforeAll(async () => {
      invPool = createPgPool({ connectionString: INV_DB!, max: 10 });
      catPool = createPgPool({ connectionString: CAT_DB!, max: 10 });
      notPool = createPgPool({ connectionString: NOT_DB!, max: 10 });

      await runMigrations(
        invPool,
        path.resolve(__dirname, '../../inventory-service/migrations'),
        'up',
      );
      await runMigrations(catPool, path.resolve(__dirname, '../migrations'), 'up');
      await runMigrations(
        notPool,
        path.resolve(__dirname, '../../notification-worker/migrations'),
        'up',
      );

      invRepo = new InventoryRepository(invPool);
      catRepo = new CatalogRepository(catPool, true);
      notRepo = new NotificationRepository(notPool);
    });

    afterAll(async () => {
      await invPool?.end();
      await catPool?.end();
      await notPool?.end();
    });

    beforeEach(async () => {
      await invPool.query(
        'TRUNCATE TABLE processed_events, reservation_idempotency, outbox_events, inventory_ledger, reservations, inventory_items RESTART IDENTITY CASCADE',
      );
      await catPool.query(
        'TRUNCATE TABLE projection_checkpoints, processed_events, catalog_products, catalog_stores RESTART IDENTITY CASCADE',
      );
      await notPool.query(
        'TRUNCATE TABLE outbox_events, processed_events, notifications RESTART IDENTITY CASCADE',
      );
    });

    async function drainInventoryOutbox(): Promise<EventEnvelope[]> {
      const published: EventEnvelope[] = [];
      for (let i = 0; i < 20; i++) {
        const res = await publishNextOutboxBatch(invPool, async (_row, env) => {
          published.push(env);
        });
        if (res.published === 0) break;
      }
      return published;
    }

    it('1-2. Event delivery & duplicate delivery keep Catalog read model accurate with zero dupes', async () => {
      await invRepo.upsertStock({
        storeId: 'store-1',
        productId: 'p-1',
        productName: 'Flash Item 1',
        pricePaise: 29900,
        totalQty: 10,
        correlationId: 'c-1',
      });
      await invRepo.reserve({
        storeId: 'store-1',
        productId: 'p-1',
        userId: 'u-1',
        qty: 3,
        ttlSeconds: 300,
        correlationId: 'c-2',
      });

      const events = await drainInventoryOutbox();
      expect(events).toHaveLength(2);

      // Deliver once, then duplicate every event
      let offset = 0;
      for (const env of [...events, ...events]) {
        await catRepo.applyInventoryEvent(env, {
          topic: 'inventory.events',
          partition: 0,
          offset: String(offset++),
          key: env.aggregate_id,
        });
      }

      const catalog = await catRepo.getStoreProducts('store-1');
      expect(catalog?.products).toHaveLength(1);
      expect(catalog?.products[0]?.available_qty).toBe(7);
      expect(catalog?.products[0]?.reserved_qty).toBe(3);
      expect(catalog?.products[0]?.aggregate_version).toBe(2);
      expect(catalog?.products[0]?.price_paise).toBe(29900);
    });

    it('3. Out-of-order delivery: stale event ignored; sequence gap raises SequenceGapError & rolls back Inbox', async () => {
      const base: EventEnvelope = {
        event_id: randomUUID(),
        event_type: 'inventory.product.updated',
        event_version: 1,
        aggregate_type: 'inventory_item',
        aggregate_id: 'store-gap:p-gap',
        aggregate_version: 1,
        occurred_at: new Date().toISOString(),
        correlation_id: 'c-1',
        trace_id: null,
        producer: 'inventory-service',
        payload: {
          store_id: 'store-gap',
          product_id: 'p-gap',
          product_name: 'Gap Item',
          price_paise: 10000,
          currency: 'INR',
          total_qty: 10,
          available_qty: 10,
          reserved_qty: 0,
          confirmed_qty: 0,
          is_flash_sale: true,
          reset_epoch: 1,
          reason: 'SEED',
        },
      };
      const v2: EventEnvelope = {
        ...base,
        event_id: randomUUID(),
        event_type: 'inventory.reservation.created',
        aggregate_version: 2,
        payload: { ...base.payload, available_qty: 9, reserved_qty: 1 },
      };
      const v3: EventEnvelope = {
        ...base,
        event_id: randomUUID(),
        event_type: 'inventory.reservation.created',
        aggregate_version: 3,
        payload: { ...base.payload, available_qty: 8, reserved_qty: 2 },
      };

      await catRepo.applyInventoryEvent(base, {
        topic: 'inventory.events',
        partition: 0,
        offset: '0',
        key: base.aggregate_id,
      });

      // v3 arriving before v2 MUST throw SequenceGapError and NOT mark v3 processed!
      await expect(
        catRepo.applyInventoryEvent(v3, {
          topic: 'inventory.events',
          partition: 0,
          offset: '1',
          key: v3.aggregate_id,
        }),
      ).rejects.toThrow(SequenceGapError);

      const processed = await catPool.query<{ cnt: string }>(
        'SELECT COUNT(*)::text AS cnt FROM processed_events WHERE event_id = $1',
        [v3.event_id],
      );
      expect(processed.rows[0]?.cnt).toBe('0');

      // Now v2 arrives, then retry v3 -> both apply cleanly in order!
      await catRepo.applyInventoryEvent(v2, {
        topic: 'inventory.events',
        partition: 0,
        offset: '1',
        key: v2.aggregate_id,
      });
      await catRepo.applyInventoryEvent(v3, {
        topic: 'inventory.events',
        partition: 0,
        offset: '2',
        key: v3.aggregate_id,
      });

      // Late stale v1 (different event_id) is ignored
      await catRepo.applyInventoryEvent(
        { ...base, event_id: randomUUID() },
        { topic: 'inventory.events', partition: 0, offset: '3', key: base.aggregate_id },
      );

      const catalog = await catRepo.getStoreProducts('store-gap');
      expect(catalog?.products[0]?.available_qty).toBe(8);
      expect(catalog?.products[0]?.aggregate_version).toBe(3);
    });

    it('4-5. Consumer restart, mid-processing retry, and poison-pill DLQ routing', async () => {
      const dlq: DlqEnvelope[] = [];
      const metrics = new MessagingMetrics(new AppMetrics('dlq-test').registry);
      const logger = createLogger('dlq-test', 'silent');

      // Poison pill invalid JSON -> retries exhausted -> routed to DLQ
      const poison = await processMessageWithRetryAndDlq({
        rawValue: '{not-valid-json',
        meta: { topic: 'inventory.events', partition: 1, offset: '99', key: 'store-1:p-1' },
        consumerGroup: 'catalog-projector',
        handler: async () => undefined,
        sendToDlq: async (_topic, env) => {
          dlq.push(env);
        },
        metrics,
        logger,
        retryPolicy: { maxAttempts: 3, baseDelayMs: 5 },
      });
      expect(poison.outcome).toBe('dlq');
      expect(poison.attempts).toBe(3);
      expect(dlq).toHaveLength(1);
      expect(dlq[0]?.error_code).toBe('INVALID_JSON');

      // Transient failure on attempt 1, succeeds on attempt 2
      let tries = 0;
      const validEnv: EventEnvelope = {
        event_id: randomUUID(),
        event_type: 'inventory.product.updated',
        event_version: 1,
        aggregate_type: 'inventory_item',
        aggregate_id: 'store-r:p-r',
        aggregate_version: 1,
        occurred_at: new Date().toISOString(),
        correlation_id: 'c-retry',
        trace_id: null,
        producer: 'inventory-service',
        payload: {
          store_id: 'store-r',
          product_id: 'p-r',
          product_name: 'Retry Item',
          price_paise: 19900,
          currency: 'INR',
          total_qty: 5,
          available_qty: 5,
          reserved_qty: 0,
          confirmed_qty: 0,
          is_flash_sale: true,
          reset_epoch: 1,
          reason: 'SEED',
        },
      };
      const recovered = await processMessageWithRetryAndDlq({
        rawValue: JSON.stringify(validEnv),
        meta: {
          topic: 'inventory.events',
          partition: 0,
          offset: '100',
          key: validEnv.aggregate_id,
        },
        consumerGroup: 'catalog-projector',
        handler: async (env, meta) => {
          tries++;
          if (tries === 1) throw new Error('TRANSIENT_DB_BLIP');
          await catRepo.applyInventoryEvent(env, meta);
        },
        sendToDlq: async (_topic, env) => {
          dlq.push(env);
        },
        metrics,
        logger,
        retryPolicy: { maxAttempts: 3, baseDelayMs: 5 },
      });
      expect(recovered.outcome).toBe('processed');
      expect(recovered.attempts).toBe(2);
      expect((await catRepo.getStoreProducts('store-r'))?.products[0]?.available_qty).toBe(5);
    });

    it('6-7. Broker outage & outbox retry preserve strict ordering without dual writes', async () => {
      await invRepo.upsertStock({
        storeId: 'store-b',
        productId: 'p-b',
        totalQty: 5,
        correlationId: 'c-b1',
      });
      await invRepo.reserve({
        storeId: 'store-b',
        productId: 'p-b',
        userId: 'u-1',
        qty: 1,
        ttlSeconds: 300,
        correlationId: 'c-b2',
      });

      // Broker is down -> publisher fails on v1, does NOT publish v2 ahead of v1!
      const failedRes = await publishNextOutboxBatch(invPool, async () => {
        throw new Error('BROKER_UNAVAILABLE');
      });
      expect(failedRes.published).toBe(0);
      expect(failedRes.failed).toBe(1);

      const row1 = await invPool.query<{ attempts: number; last_error: string }>(
        'SELECT attempts, last_error FROM outbox_events ORDER BY seq ASC LIMIT 1',
      );
      expect(row1.rows[0]?.attempts).toBe(1);
      expect(row1.rows[0]?.last_error).toContain('BROKER_UNAVAILABLE');

      // Reset backoff timer (simulating broker returning after backoff)
      await invPool.query("UPDATE outbox_events SET next_attempt_at = now() - interval '1 second'");
      const drained = await drainInventoryOutbox();
      expect(drained.map((e) => e.aggregate_version)).toEqual([1, 2]);
    });

    it('8-9. Full Catalog projection rebuild & replay achieve 100% parity without corrupting Inventory', async () => {
      await invRepo.upsertStock({
        storeId: 'store-rb',
        productId: 'sku-rb',
        totalQty: 20,
        correlationId: 'c-rb0',
      });
      await invRepo.reserve({
        storeId: 'store-rb',
        productId: 'sku-rb',
        userId: 'u-1',
        qty: 4,
        ttlSeconds: 300,
        correlationId: 'c-rb1',
      });
      await invRepo.reserve({
        storeId: 'store-rb',
        productId: 'sku-rb',
        userId: 'u-2',
        qty: 3,
        ttlSeconds: 300,
        correlationId: 'c-rb2',
      });
      const events = await drainInventoryOutbox();

      // Rebuild twice with scrambled input order -> exact parity with inventory_db
      const scrambled = [...events].reverse();
      await catRepo.rebuildFromEvents(scrambled);
      await catRepo.rebuildFromEvents(scrambled);

      const invItem = await invRepo.getStock('store-rb', 'sku-rb');
      const catStore = await catRepo.getStoreProducts('store-rb');
      expect(catStore?.products[0]?.available_qty).toBe(invItem?.available_qty);
      expect(catStore?.products[0]?.reserved_qty).toBe(invItem?.reserved_qty);
      expect(catStore?.products[0]?.confirmed_qty).toBe(invItem?.confirmed_qty);
      expect((await invRepo.verifyInvariants()).ok).toBe(true);
    });

    it('10. Cache hit/miss, event-driven invalidation, and Redis-down fallback to catalog_db', async () => {
      const redis = new InMemoryRedisMock();
      const cache = new CatalogCache(
        redis,
        30,
        new CatalogCacheMetrics(new AppMetrics('cache-test').registry),
      );

      await invRepo.upsertStock({
        storeId: 'store-c',
        productId: 'sku-c',
        totalQty: 10,
        correlationId: 'c-1',
      });
      const [e1] = await drainInventoryOutbox();
      await catRepo.applyInventoryEvent(e1!, {
        topic: 'inventory.events',
        partition: 0,
        offset: '0',
        key: e1!.aggregate_id,
      });

      // Cold read -> catalog_db, populates Redis
      const first = await cache.getOrLoad('store-c', () => catRepo.getStoreProducts('store-c'));
      expect(first.servedFrom).toBe('catalog_db');
      expect(first.data?.products[0]?.available_qty).toBe(10);

      // Warm read -> Redis hit
      const second = await cache.getOrLoad('store-c', () => catRepo.getStoreProducts('store-c'));
      expect(second.servedFrom).toBe('redis');

      // Reserve stock -> apply event -> invalidate Redis -> next read sees fresh qty 8
      await invRepo.reserve({
        storeId: 'store-c',
        productId: 'sku-c',
        userId: 'u-1',
        qty: 2,
        ttlSeconds: 300,
        correlationId: 'c-2',
      });
      const [e2] = await drainInventoryOutbox();
      const applied = await catRepo.applyInventoryEvent(e2!, {
        topic: 'inventory.events',
        partition: 0,
        offset: '1',
        key: e2!.aggregate_id,
      });
      if (applied.applied && applied.storeId) await cache.invalidateStore(applied.storeId);

      const third = await cache.getOrLoad('store-c', () => catRepo.getStoreProducts('store-c'));
      expect(third.servedFrom).toBe('catalog_db');
      expect(third.data?.products[0]?.available_qty).toBe(8);

      // Redis outage -> seamless fallback to catalog_db
      redis.failNext = true;
      const fourth = await cache.getOrLoad('store-c', () => catRepo.getStoreProducts('store-c'));
      expect(fourth.servedFrom).toBe('catalog_db');
      expect(fourth.data?.products[0]?.available_qty).toBe(8);
    });

    it('11. Notification retry rolls back on sink failure and dispatches EXACTLY ONCE on replay', async () => {
      let attempts = 0;
      const sent: string[] = [];
      const flakyRepo = new NotificationRepository(notPool, async (n) => {
        attempts++;
        if (attempts === 1) throw new Error('SMTP_TIMEOUT');
        sent.push(`${n.orderId}:${n.templateType}`);
      });

      const orderId = randomUUID();
      const env: EventEnvelope = {
        event_id: randomUUID(),
        event_type: 'order.confirmed',
        event_version: 1,
        aggregate_type: 'order',
        aggregate_id: orderId,
        aggregate_version: 3,
        occurred_at: new Date().toISOString(),
        correlation_id: 'corr-notif',
        trace_id: null,
        producer: 'checkout-service',
        payload: { order_id: orderId, user_id: 'u-1' },
      };
      const meta = { topic: 'order.events', partition: 0, offset: '0', key: orderId };

      // Attempt 1 fails -> rolled back!
      await expect(flakyRepo.processEvent(env, meta)).rejects.toThrow('SMTP_TIMEOUT');
      expect(await notRepo.getByOrderId(orderId)).toHaveLength(0);

      // Attempt 2 succeeds -> 1 notification + 1 notification.dispatched outbox event
      const ok = await flakyRepo.processEvent(env, meta);
      expect(ok.dispatched).toBe(true);

      // Replay same event AND different event_id for same (order_id, template, channel) -> no-op!
      const dup1 = await flakyRepo.processEvent(env, meta);
      const dup2 = await flakyRepo.processEvent({ ...env, event_id: randomUUID() }, meta);
      expect(dup1.duplicate).toBe(true);
      expect(dup2.duplicate).toBe(true);

      expect(sent).toHaveLength(1);
      expect(await notRepo.getByOrderId(orderId)).toHaveLength(1);
      const outbox = await notPool.query<{ cnt: string }>(
        "SELECT COUNT(*)::text AS cnt FROM outbox_events WHERE event_type = 'notification.dispatched'",
      );
      expect(outbox.rows[0]?.cnt).toBe('1');
    });
  },
);
