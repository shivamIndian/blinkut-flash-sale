import fs from 'node:fs';
import path from 'node:path';
import { createRequire } from 'node:module';
import { performance } from 'node:perf_hooks';

const require = createRequire(import.meta.url);
const ROOT = path.resolve(import.meta.dirname, '..');
const gwResolve = { paths: [path.join(ROOT, 'services/api-gateway')] };
require(require.resolve('reflect-metadata', gwResolve));

const INV_DB = process.env.TEST_INVENTORY_DATABASE_URL;
const CHK_DB = process.env.TEST_CHECKOUT_DATABASE_URL;
const PAY_DB = process.env.TEST_PAYMENT_DATABASE_URL;
if (!INV_DB || !CHK_DB || !PAY_DB) {
  console.error('TEST_INVENTORY_DATABASE_URL, TEST_CHECKOUT_DATABASE_URL, TEST_PAYMENT_DATABASE_URL required');
  process.exit(1);
}

const STOCK = Number(process.env.LOAD_STOCK || 100);
const USERS = Number(process.env.LOAD_USERS || 400);
const CONCURRENCY = Number(process.env.LOAD_CONCURRENCY || 50);
const TOTAL_RESERVE_ATTEMPTS = Number(process.env.LOAD_ATTEMPTS || 400);
const WEBHOOK_SECRET = process.env.PAYMENT_WEBHOOK_SECRET || 'whsec_aiopen_r2_test';
const INTERNAL_TOKEN = 'loadtest-internal-token-12345678';
const JWT_SECRET = 'loadtest-jwt-secret-value-12345678';

const { NestFactory } = require(require.resolve('@nestjs/core', gwResolve));
const { Module } = require(require.resolve('@nestjs/common', gwResolve));
const { createPgPool } = require(path.join(ROOT, 'packages/database/dist/index.js'));
const { AppMetrics, GlobalHttpExceptionFilter, createLogger } = require(path.join(ROOT, 'packages/observability/dist/index.js'));
const { publishNextOutboxBatch } = require(path.join(ROOT, 'packages/outbox/dist/index.js'));
const { signWebhookPayload } = require(path.join(ROOT, 'packages/security/dist/index.js'));
const { HTTP_HEADERS } = require(path.join(ROOT, 'packages/contracts/dist/index.js'));

const { InventoryRepository } = require(path.join(ROOT, 'services/inventory-service/dist/inventory.repository.js'));
const { InventoryBonusService } = require(path.join(ROOT, 'services/inventory-service/dist/bonus-features.js'));
const { InventoryMetrics } = require(path.join(ROOT, 'services/inventory-service/dist/inventory.metrics.js'));
const { INVENTORY_BONUS, INVENTORY_METRICS, INVENTORY_REPO, INVENTORY_SETTINGS, InventoryController } = require(
  path.join(ROOT, 'services/inventory-service/dist/inventory.controller.js'),
);

const { PaymentRepository } = require(path.join(ROOT, 'services/payment-service/dist/payment.repository.js'));
const { PAYMENT_METRICS, PAYMENT_REPO, PAYMENT_SETTINGS, PaymentController, PaymentMetrics } = require(
  path.join(ROOT, 'services/payment-service/dist/payment.controller.js'),
);

const { CheckoutRepository } = require(path.join(ROOT, 'services/checkout-service/dist/checkout.repository.js'));
const { CheckoutSagaService } = require(path.join(ROOT, 'services/checkout-service/dist/checkout.saga.js'));
const { CHECKOUT_INTERNAL_TOKEN, CHECKOUT_REPO, CHECKOUT_SAGA, CheckoutController } = require(
  path.join(ROOT, 'services/checkout-service/dist/checkout.controller.js'),
);

const { GATEWAY_CONFIG, GatewayController, TRAFFIC_CONTROL } = require(
  path.join(ROOT, 'services/api-gateway/dist/gateway.controller.js'),
);
const { TrafficControlService, TrafficMetrics } = require(
  path.join(ROOT, 'services/api-gateway/dist/traffic-control.js'),
);

function percentile(sorted, p) {
  if (sorted.length === 0) return 0;
  const idx = Math.min(sorted.length - 1, Math.ceil((p / 100) * sorted.length) - 1);
  return Number(sorted[idx].toFixed(2));
}

async function bootApp(controllers, providers, rawBody = false) {
  class Mod {}
  Module({ controllers, providers })(Mod);
  const app = await NestFactory.create(Mod, { logger: false, rawBody });
  app.useGlobalFilters(new GlobalHttpExceptionFilter(createLogger('loadtest', 'silent')));
  await app.listen(0, '127.0.0.1');
  const addr = app.getHttpServer().address();
  return { app, url: `http://127.0.0.1:${addr.port}` };
}

function makeNoopRedis() {
  return {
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
  };
}

async function main() {
  const invPool = createPgPool({ connectionString: INV_DB, max: 25 });
  const chkPool = createPgPool({ connectionString: CHK_DB, max: 25 });
  const payPool = createPgPool({ connectionString: PAY_DB, max: 25 });

  await invPool.query('TRUNCATE TABLE processed_events, reservation_idempotency, outbox_events, inventory_ledger, reservations, inventory_items RESTART IDENTITY CASCADE');
  await chkPool.query('TRUNCATE TABLE processed_events, outbox_events, idempotency_keys, order_state_transitions, orders RESTART IDENTITY CASCADE');
  await payPool.query('TRUNCATE TABLE outbox_events, outbound_webhook_jobs, webhook_deliveries, payment_refunds, payments RESTART IDENTITY CASCADE');

  const invRepo = new InventoryRepository(invPool);
  const chkRepo = new CheckoutRepository(chkPool);
  const payRepo = new PaymentRepository(payPool);

  const inv = await bootApp(
    [InventoryController],
    [
      { provide: INVENTORY_REPO, useValue: invRepo },
      { provide: INVENTORY_BONUS, useValue: new InventoryBonusService(invPool, invRepo) },
      { provide: INVENTORY_METRICS, useValue: new InventoryMetrics(new AppMetrics('inv-lt').registry) },
      { provide: INVENTORY_SETTINGS, useValue: { internalServiceToken: INTERNAL_TOKEN, reservationTtlSeconds: 300, maxReservationQty: 10 } },
    ],
  );
  const pay = await bootApp(
    [PaymentController],
    [
      { provide: PAYMENT_REPO, useValue: payRepo },
      { provide: PAYMENT_METRICS, useValue: new PaymentMetrics(new AppMetrics('pay-lt').registry) },
      {
        provide: PAYMENT_SETTINGS,
        useValue: {
          internalServiceToken: INTERNAL_TOKEN,
          webhookSecret: WEBHOOK_SECRET,
          webhookReplayWindowSec: 300,
          mockDelayMs: 0,
          mockFailureRate: 0,
        },
      },
    ],
    true,
  );
  const saga = new CheckoutSagaService(chkRepo, {
    internalServiceToken: INTERNAL_TOKEN,
    inventoryServiceUrl: inv.url,
    paymentServiceUrl: pay.url,
    paymentTimeoutSeconds: 120,
    idempotencyTtlHours: 24,
  });
  const chk = await bootApp(
    [CheckoutController],
    [
      { provide: CHECKOUT_REPO, useValue: chkRepo },
      { provide: CHECKOUT_SAGA, useValue: saga },
      { provide: CHECKOUT_INTERNAL_TOKEN, useValue: INTERNAL_TOKEN },
    ],
  );
  const gw = await bootApp(
    [GatewayController],
    [
      {
        provide: GATEWAY_CONFIG,
        useValue: {
          jwtSecret: JWT_SECRET,
          jwtExpiresInSec: 3600,
          internalServiceToken: INTERNAL_TOKEN,
          evalModeEnabled: true,
          evalSetupSecret: '',
          catalogServiceUrl: 'http://127.0.0.1:1',
          inventoryServiceUrl: inv.url,
          checkoutServiceUrl: chk.url,
          paymentServiceUrl: pay.url,
        },
      },
      {
        provide: TRAFFIC_CONTROL,
        useValue: new TrafficControlService(
          makeNoopRedis(),
          {
            admissionMode: 'eval_bypass_waiting_room',
            rateLimitMaxRequests: 10000,
            rateLimitWindowSec: 60,
            admissionMaxInflight: 200,
            waitingRoomActiveCap: 200,
            waitingRoomPermitTtlSec: 120,
          },
          new TrafficMetrics(new AppMetrics('gw-lt').registry),
        ),
      },
    ],
    true,
  );

  try {
    // 1. Seed via /api/eval/setup
    const setupResp = await fetch(`${gw.url}/api/eval/setup`, {
      method: 'POST',
      headers: { 'content-type': 'application/json' },
      body: JSON.stringify({ store_id: 'store-lt', product_id: 'prod-lt', stock: STOCK, users: USERS }),
    });
    const { users } = await setupResp.json();

    // 2. Bounded-concurrency wave of TOTAL_RESERVE_ATTEMPTS reservations + checkout + signed webhooks
    const latencies = [];
    let count201 = 0;
    let count409 = 0;
    let count429 = 0;
    let unexpectedErrors = 0;
    let totalHttpRequests = 0;
    const pendingOrders = [];

    const startAll = performance.now();
    let nextIdx = 0;

    async function worker() {
      while (true) {
        const i = nextIdx++;
        if (i >= TOTAL_RESERVE_ATTEMPTS) return;
        const user = users[i % users.length];

        const t0 = performance.now();
        const rResp = await fetch(`${gw.url}/api/cart/reserve`, {
          method: 'POST',
          headers: { 'content-type': 'application/json', authorization: `Bearer ${user.token}` },
          body: JSON.stringify({ store_id: 'store-lt', product_id: 'prod-lt', qty: 1 }),
        });
        latencies.push(performance.now() - t0);
        totalHttpRequests++;

        if (rResp.status === 409) {
          count409++;
          continue;
        }
        if (rResp.status === 429) {
          count429++;
          continue;
        }
        if (rResp.status !== 201) {
          unexpectedErrors++;
          continue;
        }
        count201++;
        const { reservation_id } = await rResp.json();

        const t1 = performance.now();
        const cResp = await fetch(`${gw.url}/api/checkout`, {
          method: 'POST',
          headers: {
            'content-type': 'application/json',
            authorization: `Bearer ${user.token}`,
            'Idempotency-Key': `lt-chk-${reservation_id}`,
          },
          body: JSON.stringify({ reservation_id }),
        });
        latencies.push(performance.now() - t1);
        totalHttpRequests++;
        if (cResp.status !== 201 && cResp.status !== 200) {
          unexpectedErrors++;
          continue;
        }
        const ord = await cResp.json();
        pendingOrders.push({ orderId: ord.id, paymentId: ord.payment_id, token: user.token });

        const rawWh = Buffer.from(
          JSON.stringify({
            event_id: `evt_lt_${ord.id}`,
            event_type: 'payment.succeeded',
            payment_id: ord.payment_id,
            order_id: ord.id,
            occurred_at: new Date().toISOString(),
          }),
          'utf8',
        );
        const t2 = performance.now();
        const wResp = await fetch(`${gw.url}/api/payments/webhook`, {
          method: 'POST',
          headers: {
            'content-type': 'application/json',
            [HTTP_HEADERS.WEBHOOK_SIGNATURE]: signWebhookPayload(rawWh, WEBHOOK_SECRET),
          },
          body: rawWh,
        });
        latencies.push(performance.now() - t2);
        totalHttpRequests++;
        if (!wResp.ok) unexpectedErrors++;
      }
    }

    await Promise.all(Array.from({ length: CONCURRENCY }, () => worker()));

    // 3. Drain payment outbox into checkout-service Inbox
    while (true) {
      const drained = await publishNextOutboxBatch(payPool, async (_row, env) => {
        const resp = await fetch(`${chk.url}/internal/events/payment`, {
          method: 'POST',
          headers: {
            'content-type': 'application/json',
            [HTTP_HEADERS.INTERNAL_SERVICE_TOKEN]: INTERNAL_TOKEN,
          },
          body: JSON.stringify(env),
        });
        if (!resp.ok) throw new Error(`relay ${resp.status}`);
      }, 100);
      if (drained.published === 0) break;
    }

    // 4. Verify every order status via GET /api/orders/:id
    let confirmedOrders = 0;
    for (const o of pendingOrders) {
      const oResp = await fetch(`${gw.url}/api/orders/${o.orderId}`, {
        headers: { authorization: `Bearer ${o.token}` },
      });
      const oBody = await oResp.json();
      if (oBody.status === 'CONFIRMED') confirmedOrders++;
    }

    const totalSec = (performance.now() - startAll) / 1000;
    const invariants = await invRepo.verifyInvariants();
    latencies.sort((a, b) => a - b);

    const report = {
      runner: 'local-node-http-harness (real NestJS HTTP servers + real PostgreSQL 18.3)',
      k6_binary_executed: false,
      note: 'k6 binary is not installed and Docker daemon is stopped on this host; run tests/load/flash-sale.js via k6 or grafana/k6 against the live Compose/deployed BASE_URL.',
      measured_at: new Date().toISOString(),
      stock: STOCK,
      reserve_attempts: TOTAL_RESERVE_ATTEMPTS,
      concurrency: CONCURRENCY,
      total_http_requests: totalHttpRequests,
      duration_sec: Number(totalSec.toFixed(3)),
      requests_per_second: Number((totalHttpRequests / totalSec).toFixed(2)),
      p50_ms: percentile(latencies, 50),
      p95_ms: percentile(latencies, 95),
      p99_ms: percentile(latencies, 99),
      error_rate: Number((unexpectedErrors / totalHttpRequests).toFixed(6)),
      reserve_409_count: count409,
      reserve_429_count: count429,
      successful_reservations: count201,
      confirmed_orders: confirmedOrders,
      oversell_count: invariants.oversellCount,
      invariants_ok: invariants.ok,
    };

    const outDir = path.join(ROOT, 'tests/load/results');
    fs.mkdirSync(outDir, { recursive: true });
    fs.writeFileSync(path.join(outDir, 'local-node-load-summary.json'), JSON.stringify(report, null, 2));
    console.log(JSON.stringify(report, null, 2));

    if (report.oversell_count !== 0 || !report.invariants_ok || confirmedOrders !== STOCK || unexpectedErrors !== 0) {
      process.exitCode = 1;
    }
  } finally {
    await gw.app.close();
    await chk.app.close();
    await pay.app.close();
    await inv.app.close();
    await invPool.end();
    await chkPool.end();
    await payPool.end();
  }
}

main().catch((err) => {
  console.error(err);
  process.exit(1);
});
