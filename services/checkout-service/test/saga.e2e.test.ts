import { randomUUID } from 'node:crypto';
import path from 'node:path';
import type { Pool } from 'pg';
import { Test } from '@nestjs/testing';
import type { INestApplication } from '@nestjs/common';
import request from 'supertest';
import { createPgPool, runMigrations } from '@blinkut/database';
import { publishNextOutboxBatch } from '@blinkut/outbox';
import { AppMetrics, GlobalHttpExceptionFilter, createLogger } from '@blinkut/observability';
import { signWebhookPayload } from '@blinkut/security';
import { HTTP_HEADERS } from '@blinkut/contracts';

// Import controllers/services directly from sibling workspaces for true multi-service HTTP E2E
import { InventoryRepository } from '../../inventory-service/src/inventory.repository';
import { InventoryBonusService } from '../../inventory-service/src/bonus-features';
import { InventoryMetrics } from '../../inventory-service/src/inventory.metrics';
import {
  INVENTORY_BONUS,
  INVENTORY_METRICS,
  INVENTORY_REPO,
  INVENTORY_SETTINGS,
  InventoryController,
} from '../../inventory-service/src/inventory.controller';
import { PaymentRepository } from '../../payment-service/src/payment.repository';
import {
  PAYMENT_METRICS,
  PAYMENT_REPO,
  PAYMENT_SETTINGS,
  PaymentController,
  PaymentMetrics,
} from '../../payment-service/src/payment.controller';
import {
  GATEWAY_CONFIG,
  GatewayController,
  TRAFFIC_CONTROL,
} from '../../api-gateway/src/gateway.controller';
import {
  TrafficControlService,
  TrafficMetrics,
  type TrafficRedisClient,
} from '../../api-gateway/src/traffic-control';
import { CheckoutRepository } from '../src/checkout.repository';
import { CheckoutSagaService } from '../src/checkout.saga';
import {
  CHECKOUT_INTERNAL_TOKEN,
  CHECKOUT_REPO,
  CHECKOUT_SAGA,
  CheckoutController,
} from '../src/checkout.controller';

const INV_DB = process.env.TEST_INVENTORY_DATABASE_URL;
const CHK_DB = process.env.TEST_CHECKOUT_DATABASE_URL;
const PAY_DB = process.env.TEST_PAYMENT_DATABASE_URL;
const WEBHOOK_SECRET = process.env.PAYMENT_WEBHOOK_SECRET ?? 'whsec_aiopen_r2_test';
const INTERNAL_TOKEN = 'e2e-internal-service-token-123456';
const JWT_SECRET = 'e2e-jwt-secret-value-1234567890';

const describeE2E = INV_DB && CHK_DB && PAY_DB ? describe : describe.skip;

describeE2E('Stage 5 — End-to-End Checkout Saga & Payment Integration (Real PostgreSQL 18)', () => {
  let invPool: Pool;
  let chkPool: Pool;
  let payPool: Pool;

  let invRepo: InventoryRepository;
  let chkRepo: CheckoutRepository;
  let payRepo: PaymentRepository;
  let saga: CheckoutSagaService;

  let invApp: INestApplication;
  let payApp: INestApplication;
  let chkApp: INestApplication;
  let gwApp: INestApplication;

  let invUrl: string;
  let payUrl: string;
  let chkUrl: string;
  let gwUrl: string;

  async function startServiceApp(
    moduleMeta: Parameters<typeof Test.createTestingModule>[0],
    rawBody = false,
  ) {
    const mod = await Test.createTestingModule(moduleMeta).compile();
    const app = mod.createNestApplication({ rawBody });
    app.useGlobalFilters(new GlobalHttpExceptionFilter(createLogger('e2e', 'silent')));
    await app.listen(0, '127.0.0.1');
    const addr = app.getHttpServer().address();
    const url = `http://127.0.0.1:${addr.port}`;
    return { app, url };
  }

  /**
   * Simulates the Redpanda relay draining payment_db.outbox_events into checkout-service's
   * idempotent Inbox endpoint (POST /internal/events/payment).
   */
  async function relayPaymentOutbox(): Promise<number> {
    let total = 0;
    for (let i = 0; i < 10; i++) {
      const res = await publishNextOutboxBatch(payPool, async (_row, env) => {
        const resp = await fetch(`${chkUrl}/internal/events/payment`, {
          method: 'POST',
          headers: {
            'content-type': 'application/json',
            [HTTP_HEADERS.INTERNAL_SERVICE_TOKEN]: INTERNAL_TOKEN,
            [HTTP_HEADERS.CORRELATION_ID]: env.correlation_id,
          },
          body: JSON.stringify(env),
        });
        if (!resp.ok) throw new Error(`Relay failed: ${resp.status}`);
      });
      total += res.published;
      if (res.published === 0) break;
    }
    return total;
  }

  async function sendSignedWebhook(rawJsonString: string, opts?: { secret?: string; ts?: number }) {
    const rawBuf = Buffer.from(rawJsonString, 'utf8');
    const sig = signWebhookPayload(rawBuf, opts?.secret ?? WEBHOOK_SECRET, opts?.ts);
    return fetch(`${gwUrl}/api/payments/webhook`, {
      method: 'POST',
      headers: {
        'content-type': 'application/json',
        [HTTP_HEADERS.WEBHOOK_SIGNATURE]: sig,
      },
      body: rawBuf,
    });
  }

  async function setupAndReserve(stock = 5, users = 2) {
    const setupRes = await request(gwApp.getHttpServer())
      .post('/api/eval/setup')
      .send({ store_id: 'store-s5', product_id: 'prod-s5', stock, users });
    expect(setupRes.status).toBe(200);
    const token = setupRes.body.users[0].token as string;
    const userId = setupRes.body.users[0].id as string;

    const reserveRes = await request(gwApp.getHttpServer())
      .post('/api/cart/reserve')
      .set('authorization', `Bearer ${token}`)
      .send({ store_id: 'store-s5', product_id: 'prod-s5', qty: 1 });
    expect(reserveRes.status).toBe(201);
    return { token, userId, reservationId: reserveRes.body.reservation_id as string };
  }

  beforeAll(async () => {
    invPool = createPgPool({ connectionString: INV_DB!, max: 15 });
    chkPool = createPgPool({ connectionString: CHK_DB!, max: 15 });
    payPool = createPgPool({ connectionString: PAY_DB!, max: 15 });

    await runMigrations(
      invPool,
      path.resolve(__dirname, '../../inventory-service/migrations'),
      'up',
    );
    await runMigrations(chkPool, path.resolve(__dirname, '../migrations'), 'up');
    await runMigrations(payPool, path.resolve(__dirname, '../../payment-service/migrations'), 'up');

    invRepo = new InventoryRepository(invPool);
    chkRepo = new CheckoutRepository(chkPool);
    payRepo = new PaymentRepository(payPool);

    const invMetrics = new InventoryMetrics(new AppMetrics('inv-e2e').registry);
    const payMetrics = new PaymentMetrics(new AppMetrics('pay-e2e').registry);

    const inv = await startServiceApp({
      controllers: [InventoryController],
      providers: [
        { provide: INVENTORY_REPO, useValue: invRepo },
        { provide: INVENTORY_BONUS, useValue: new InventoryBonusService(invPool, invRepo) },
        { provide: INVENTORY_METRICS, useValue: invMetrics },
        {
          provide: INVENTORY_SETTINGS,
          useValue: {
            internalServiceToken: INTERNAL_TOKEN,
            reservationTtlSeconds: 300,
            maxReservationQty: 10,
          },
        },
      ],
    });
    invApp = inv.app;
    invUrl = inv.url;

    const pay = await startServiceApp(
      {
        controllers: [PaymentController],
        providers: [
          { provide: PAYMENT_REPO, useValue: payRepo },
          { provide: PAYMENT_METRICS, useValue: payMetrics },
          {
            provide: PAYMENT_SETTINGS,
            useValue: {
              internalServiceToken: INTERNAL_TOKEN,
              webhookSecret: WEBHOOK_SECRET,
              webhookReplayWindowSec: 300,
              mockDelayMs: 10,
              mockFailureRate: 0,
            },
          },
        ],
      },
      true,
    );
    payApp = pay.app;
    payUrl = pay.url;

    saga = new CheckoutSagaService(chkRepo, {
      internalServiceToken: INTERNAL_TOKEN,
      inventoryServiceUrl: invUrl,
      paymentServiceUrl: payUrl,
      paymentTimeoutSeconds: 120,
      idempotencyTtlHours: 24,
    });

    const chk = await startServiceApp({
      controllers: [CheckoutController],
      providers: [
        { provide: CHECKOUT_REPO, useValue: chkRepo },
        { provide: CHECKOUT_SAGA, useValue: saga },
        { provide: CHECKOUT_INTERNAL_TOKEN, useValue: INTERNAL_TOKEN },
      ],
    });
    chkApp = chk.app;
    chkUrl = chk.url;

    const gw = await startServiceApp(
      {
        controllers: [GatewayController],
        providers: [
          {
            provide: GATEWAY_CONFIG,
            useValue: {
              jwtSecret: JWT_SECRET,
              jwtExpiresInSec: 3600,
              internalServiceToken: INTERNAL_TOKEN,
              evalModeEnabled: true,
              evalSetupSecret: '',
              catalogServiceUrl: 'http://127.0.0.1:1',
              inventoryServiceUrl: invUrl,
              checkoutServiceUrl: chkUrl,
              paymentServiceUrl: payUrl,
            },
          },
          {
            provide: TRAFFIC_CONTROL,
            useValue: new TrafficControlService(
              {
                eval: async () => [1, 60000],
                get: async () => null,
                set: async () => 'OK',
                del: async () => 1,
                zadd: async () => 1,
                zrank: async () => null,
                zcard: async () => 0,
                zrem: async () => 0,
                zrange: async () => [],
                sadd: async () => 1,
                srem: async () => 1,
                smembers: async () => [],
                scard: async () => 0,
              } as TrafficRedisClient,
              {
                admissionMode: 'eval_bypass_waiting_room',
                rateLimitMaxRequests: 1000,
                rateLimitWindowSec: 60,
                admissionMaxInflight: 100,
                waitingRoomActiveCap: 100,
                waitingRoomPermitTtlSec: 120,
              },
              new TrafficMetrics(new AppMetrics('gw-e2e-traffic').registry),
            ),
          },
        ],
      },
      true,
    );
    gwApp = gw.app;
    gwUrl = gw.url;
  });

  afterAll(async () => {
    await gwApp?.close();
    await chkApp?.close();
    await payApp?.close();
    await invApp?.close();
    await invPool?.end();
    await chkPool?.end();
    await payPool?.end();
  });

  beforeEach(async () => {
    await invPool.query(
      'TRUNCATE TABLE processed_events, reservation_idempotency, outbox_events, inventory_ledger, reservations, inventory_items RESTART IDENTITY CASCADE',
    );
    await chkPool.query(
      'TRUNCATE TABLE processed_events, outbox_events, idempotency_keys, order_state_transitions, orders RESTART IDENTITY CASCADE',
    );
    await payPool.query(
      'TRUNCATE TABLE outbox_events, outbound_webhook_jobs, webhook_deliveries, payment_refunds, payments RESTART IDENTITY CASCADE',
    );
  });

  it('1. Successful checkout reaches CONFIRMED via pretty-printed raw-body HMAC webhook', async () => {
    const { token, reservationId } = await setupAndReserve(5);

    const chkRes = await request(gwApp.getHttpServer())
      .post('/api/checkout')
      .set('authorization', `Bearer ${token}`)
      .set('Idempotency-Key', 'idem-ok-1')
      .send({ reservation_id: reservationId });
    expect(chkRes.status).toBe(201);
    expect(chkRes.body.status).toBe('PAYMENT_PENDING');
    const orderId = chkRes.body.id as string;
    const paymentId = chkRes.body.payment_id as string;

    // Deliberately pretty-printed JSON with extra whitespace to prove raw-body HMAC verification
    const rawWebhook = `{\n  "event_id":  "evt_ok_1",\n  "event_type": "payment.succeeded",\n  "payment_id": "${paymentId}",\n  "order_id": "${orderId}",\n  "occurred_at": "${new Date().toISOString()}"\n}`;
    const whRes = await sendSignedWebhook(rawWebhook);
    expect(whRes.status).toBe(200);
    expect(await whRes.json()).toMatchObject({ received: true, duplicate: false });

    await relayPaymentOutbox();

    const ordRes = await request(gwApp.getHttpServer())
      .get(`/api/orders/${orderId}`)
      .set('authorization', `Bearer ${token}`);
    expect(ordRes.status).toBe(200);
    expect(ordRes.body.status).toBe('CONFIRMED');

    const inv = await invRepo.verifyInvariants();
    expect(inv.ok).toBe(true);
    const stock = await invRepo.getStock('store-s5', 'prod-s5');
    expect(stock?.confirmed_qty).toBe(1);
    expect(stock?.reserved_qty).toBe(0);
    expect(stock?.available_qty).toBe(4);

    const notifEvent = await chkPool.query<{ cnt: string }>(
      "SELECT COUNT(*)::text AS cnt FROM outbox_events WHERE event_type = 'order.confirmed'",
    );
    expect(notifEvent.rows[0]?.cnt).toBe('1');
  });

  it('2. Payment failure releases inventory and cancels order', async () => {
    const { token, reservationId } = await setupAndReserve(3);
    const chkRes = await request(gwApp.getHttpServer())
      .post('/api/checkout')
      .set('authorization', `Bearer ${token}`)
      .set('Idempotency-Key', 'idem-fail-1')
      .send({ reservation_id: reservationId });
    const orderId = chkRes.body.id as string;
    const paymentId = chkRes.body.payment_id as string;

    const whRes = await sendSignedWebhook(
      JSON.stringify({
        event_id: 'evt_fail_1',
        event_type: 'payment.failed',
        payment_id: paymentId,
        order_id: orderId,
        failure_code: 'CARD_DECLINED',
        occurred_at: new Date().toISOString(),
      }),
    );
    expect(whRes.status).toBe(200);
    await relayPaymentOutbox();

    const ord = await chkRepo.getOrderById(orderId);
    expect(ord?.status).toBe('CANCELLED');
    const stock = await invRepo.getStock('store-s5', 'prod-s5');
    expect(stock?.available_qty).toBe(3);
    expect(stock?.reserved_qty).toBe(0);
    expect((await invRepo.verifyInvariants()).ok).toBe(true);
  });

  it('3. Payment timeout reconciles safely, marks payment TIMED_OUT, and releases inventory', async () => {
    const { token, reservationId } = await setupAndReserve(2);
    const chkRes = await request(gwApp.getHttpServer())
      .post('/api/checkout')
      .set('authorization', `Bearer ${token}`)
      .set('Idempotency-Key', 'idem-timeout-1')
      .send({ reservation_id: reservationId });
    const orderId = chkRes.body.id as string;
    const paymentId = chkRes.body.payment_id as string;

    await chkPool.query(
      "UPDATE orders SET payment_timeout_at = now() - interval '5 seconds' WHERE id = $1",
      [orderId],
    );
    const handled = await saga.reconcileBatch(5);
    expect(handled).toBeGreaterThanOrEqual(1);

    const ord = await chkRepo.getOrderById(orderId);
    expect(ord?.status).toBe('TIMED_OUT');
    const pay = await payRepo.getById(paymentId);
    expect(pay?.status).toBe('TIMED_OUT');
    const stock = await invRepo.getStock('store-s5', 'prod-s5');
    expect(stock?.available_qty).toBe(2);
    expect(stock?.reserved_qty).toBe(0);
    expect((await invRepo.verifyInvariants()).ok).toBe(true);
  });

  it('4. Duplicate checkout with same Idempotency-Key returns same order and zero duplicate charges', async () => {
    const { token, reservationId } = await setupAndReserve(5);
    const results = await Promise.all(
      Array.from({ length: 5 }, () =>
        request(gwApp.getHttpServer())
          .post('/api/checkout')
          .set('authorization', `Bearer ${token}`)
          .set('Idempotency-Key', 'idem-dup-check')
          .send({ reservation_id: reservationId }),
      ),
    );
    const successes = results.filter((r) => r.status === 200 || r.status === 201);
    expect(successes.length).toBeGreaterThanOrEqual(1);

    // Replay after completion must return exact same order ID
    const replay = await request(gwApp.getHttpServer())
      .post('/api/checkout')
      .set('authorization', `Bearer ${token}`)
      .set('Idempotency-Key', 'idem-dup-check')
      .send({ reservation_id: reservationId });
    expect(replay.status).toBe(200);
    expect(replay.headers['idempotency-replayed']).toBe('true');

    const ordersCount = await chkPool.query<{ cnt: string }>(
      'SELECT COUNT(*)::text AS cnt FROM orders',
    );
    const payCount = await payPool.query<{ cnt: string }>(
      'SELECT COUNT(*)::text AS cnt FROM payments',
    );
    expect(ordersCount.rows[0]?.cnt).toBe('1');
    expect(payCount.rows[0]?.cnt).toBe('1');

    // Reusing same key with different reservation_id -> 409 conflict
    const mismatch = await request(gwApp.getHttpServer())
      .post('/api/checkout')
      .set('authorization', `Bearer ${token}`)
      .set('Idempotency-Key', 'idem-dup-check')
      .send({ reservation_id: randomUUID() });
    expect(mismatch.status).toBe(409);
  });

  it('5-8. Invalid sig (401), expired ts (401), duplicate & 10 concurrent webhooks (exact-once)', async () => {
    const { token, reservationId } = await setupAndReserve(5);
    const chkRes = await request(gwApp.getHttpServer())
      .post('/api/checkout')
      .set('authorization', `Bearer ${token}`)
      .set('Idempotency-Key', 'idem-wh-1')
      .send({ reservation_id: reservationId });
    const orderId = chkRes.body.id as string;
    const paymentId = chkRes.body.payment_id as string;

    const payload = JSON.stringify({
      event_id: 'evt_concurrent_1',
      event_type: 'payment.succeeded',
      payment_id: paymentId,
      order_id: orderId,
      occurred_at: new Date().toISOString(),
    });

    // Invalid secret -> 401
    expect((await sendSignedWebhook(payload, { secret: 'wrong_secret' })).status).toBe(401);

    // Expired timestamp -> 401
    const oldTs = Math.floor(Date.now() / 1000) - 600;
    expect((await sendSignedWebhook(payload, { ts: oldTs })).status).toBe(401);

    // 10 concurrent identical signed webhooks -> all 200 OK, exactly 1 transition
    const responses = await Promise.all(
      Array.from({ length: 10 }, () => sendSignedWebhook(payload)),
    );
    expect(responses.every((r) => r.status === 200)).toBe(true);
    const bodies = (await Promise.all(responses.map((r) => r.json()))) as Array<{
      duplicate: boolean;
    }>;
    expect(bodies.filter((b) => !b.duplicate).length).toBe(1);
    expect(bodies.filter((b) => b.duplicate).length).toBe(9);

    await relayPaymentOutbox();

    const payEvents = await payPool.query<{ cnt: string }>(
      "SELECT COUNT(*)::text AS cnt FROM outbox_events WHERE event_type = 'payment.succeeded'",
    );
    expect(payEvents.rows[0]?.cnt).toBe('1');
    const stock = await invRepo.getStock('store-s5', 'prod-s5');
    expect(stock?.confirmed_qty).toBe(1);
    expect((await invRepo.verifyInvariants()).ok).toBe(true);
  });

  it('9. Inventory expiration while payment pending triggers safe refund compensation (never oversells)', async () => {
    const { token, reservationId } = await setupAndReserve(1);
    const chkRes = await request(gwApp.getHttpServer())
      .post('/api/checkout')
      .set('authorization', `Bearer ${token}`)
      .set('Idempotency-Key', 'idem-exp-pay')
      .send({ reservation_id: reservationId });
    const orderId = chkRes.body.id as string;
    const paymentId = chkRes.body.payment_id as string;

    // Expire reservation before webhook arrives
    await invPool.query(
      "UPDATE reservations SET expires_at = now() - interval '5 seconds' WHERE id = $1",
      [reservationId],
    );
    expect(await invRepo.expireBatch(10)).toBe(1);

    // Late payment.succeeded arrives!
    await sendSignedWebhook(
      JSON.stringify({
        event_id: 'evt_late_exp_1',
        event_type: 'payment.succeeded',
        payment_id: paymentId,
        order_id: orderId,
        occurred_at: new Date().toISOString(),
      }),
    );
    await relayPaymentOutbox();

    const ord = await chkRepo.getOrderById(orderId);
    expect(ord?.status).toBe('REFUNDED');
    const pay = await payRepo.getById(paymentId);
    expect(pay?.status).toBe('REFUNDED');

    const stock = await invRepo.getStock('store-s5', 'prod-s5');
    expect(stock?.available_qty).toBe(1);
    expect(stock?.confirmed_qty).toBe(0);
    expect((await invRepo.verifyInvariants()).ok).toBe(true);
  });

  it('10-11. Late payment.succeeded after release / cancellation triggers REFUNDED, never CONFIRMED', async () => {
    const { token, reservationId } = await setupAndReserve(2);
    const chkRes = await request(gwApp.getHttpServer())
      .post('/api/checkout')
      .set('authorization', `Bearer ${token}`)
      .set('Idempotency-Key', 'idem-late-cancel')
      .send({ reservation_id: reservationId });
    const orderId = chkRes.body.id as string;
    const paymentId = chkRes.body.payment_id as string;

    // First failure cancels order & releases stock
    await sendSignedWebhook(
      JSON.stringify({
        event_id: 'evt_cancel_first',
        event_type: 'payment.failed',
        payment_id: paymentId,
        order_id: orderId,
        failure_code: 'NETWORK_ERROR',
        occurred_at: new Date().toISOString(),
      }),
    );
    await relayPaymentOutbox();
    expect((await chkRepo.getOrderById(orderId))?.status).toBe('CANCELLED');

    // Late success arrives after cancellation
    await sendSignedWebhook(
      JSON.stringify({
        event_id: 'evt_late_after_cancel',
        event_type: 'payment.succeeded',
        payment_id: paymentId,
        order_id: orderId,
        occurred_at: new Date().toISOString(),
      }),
    );
    await relayPaymentOutbox();

    expect((await chkRepo.getOrderById(orderId))?.status).toBe('REFUNDED');
    expect((await payRepo.getById(paymentId))?.status).toBe('REFUNDED');
    const stock = await invRepo.getStock('store-s5', 'prod-s5');
    expect(stock?.available_qty).toBe(2);
    expect(stock?.confirmed_qty).toBe(0);
    expect((await invRepo.verifyInvariants()).ok).toBe(true);
  });

  it('12. Service restart/crash recovery resumes INITIATED order with exact same payment idempotency key', async () => {
    const { userId, reservationId } = await setupAndReserve(3);
    // Simulate crash right after order persisted in INITIATED (before payment API returned)
    const crashedOrder = await chkRepo.createInitiatedOrder({
      userId,
      reservationId,
      storeId: 'store-s5',
      productId: 'prod-s5',
      qty: 1,
      amountPaise: 49900,
      currency: 'INR',
      idempotencyKey: 'idem-crash-1',
      correlationId: 'corr-crash',
    });
    expect(crashedOrder.status).toBe('INITIATED');

    // Age updated_at past recovery threshold and run reconciler (simulating restarted service)
    await chkPool.query(
      "UPDATE orders SET updated_at = now() - interval '10 seconds' WHERE id = $1",
      [crashedOrder.id],
    );
    await saga.reconcileBatch(5);

    const recovered = await chkRepo.getOrderById(crashedOrder.id);
    expect(recovered?.status).toBe('PAYMENT_PENDING');
    expect(recovered?.payment_id).toBeTruthy();

    await sendSignedWebhook(
      JSON.stringify({
        event_id: 'evt_after_crash',
        event_type: 'payment.succeeded',
        payment_id: recovered!.payment_id!,
        order_id: crashedOrder.id,
        occurred_at: new Date().toISOString(),
      }),
    );
    await relayPaymentOutbox();

    expect((await chkRepo.getOrderById(crashedOrder.id))?.status).toBe('CONFIRMED');
    const payCount = await payPool.query<{ cnt: string }>(
      'SELECT COUNT(*)::text AS cnt FROM payments',
    );
    expect(payCount.rows[0]?.cnt).toBe('1');
    expect((await invRepo.verifyInvariants()).ok).toBe(true);
  });
});
