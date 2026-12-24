import http from 'k6/http';
import { check, sleep } from 'k6';
import { Counter, Gauge, Rate, Trend } from 'k6/metrics';

/**
 * Blinkut Flash Sale — k6 Load & Correctness Test
 *
 * Usage (local binary):
 *   k6 run -e BASE_URL=http://localhost:3000 -e STOCK=100 -e USERS=200 -e VUS=50 tests/load/flash-sale.js
 *
 * Usage (Docker grafana/k6):
 *   docker run --rm -i --network host -v "${PWD}/tests/load:/work" -w /work \
 *     -e BASE_URL=http://127.0.0.1:3000 -e STOCK=100 -e USERS=200 -e VUS=50 \
 *     grafana/k6 run flash-sale.js
 */
const BASE_URL = (__ENV.BASE_URL || 'http://localhost:3000').replace(/\/$/, '');
const STORE_ID = __ENV.STORE_ID || 'store-load-1';
const PRODUCT_ID = __ENV.PRODUCT_ID || 'product-load-1';
const STOCK = Number(__ENV.STOCK || 100);
const USERS = Number(__ENV.USERS || 200);
const VUS = Number(__ENV.VUS || 50);
const DURATION = __ENV.DURATION || '20s';
const WEBHOOK_POLL_TIMEOUT_SEC = Number(__ENV.WEBHOOK_POLL_TIMEOUT_SEC || 15);
const EVAL_SETUP_SECRET = __ENV.EVAL_SETUP_SECRET || '';

const reserve201 = new Counter('reserve_201_success');
const reserve409 = new Counter('reserve_409_sold_out');
const reserve429 = new Counter('reserve_429_load_shed');
const reserveErrors = new Counter('reserve_unexpected_errors');
const checkoutCreated = new Counter('checkout_created');
const ordersConfirmed = new Counter('orders_confirmed');
const oversellCount = new Gauge('oversell_count');
const reserveLatency = new Trend('reserve_duration_ms', true);
const errorRate = new Rate('unexpected_http_error_rate');

export const options = {
  scenarios: {
    flash_sale_drop: {
      executor: 'ramping-vus',
      startVUs: 0,
      stages: [
        { duration: '3s', target: VUS },
        { duration: DURATION, target: VUS },
        { duration: '2s', target: 0 },
      ],
      gracefulStop: '20s',
    },
  },
  thresholds: {
    oversell_count: ['value==0'],
    unexpected_http_error_rate: ['rate<0.01'],
    http_req_duration: ['p(95)<2000', 'p(99)<5000'],
  },
};

export function setup() {
  const headers = { 'Content-Type': 'application/json' };
  if (EVAL_SETUP_SECRET) {
    headers['X-Eval-Secret'] = EVAL_SETUP_SECRET;
  }
  const resp = http.post(
    `${BASE_URL}/api/eval/setup`,
    JSON.stringify({ store_id: STORE_ID, product_id: PRODUCT_ID, stock: STOCK, users: USERS }),
    { headers },
  );
  check(resp, { 'eval setup returned 200': (r) => r.status === 200 });
  if (resp.status !== 200) {
    throw new Error(`POST /api/eval/setup failed: HTTP ${resp.status} ${resp.body}`);
  }
  const data = resp.json();
  return { users: data.users, stock: STOCK };
}

export default function (data) {
  const userIdx = (__VU - 1 + __ITER) % data.users.length;
  const user = data.users[userIdx];
  const authHeaders = {
    'Content-Type': 'application/json',
    Authorization: `Bearer ${user.token}`,
    'X-Correlation-Id': `k6-${__VU}-${__ITER}`,
  };

  const reserveResp = http.post(
    `${BASE_URL}/api/cart/reserve`,
    JSON.stringify({ store_id: STORE_ID, product_id: PRODUCT_ID, qty: 1 }),
    { headers: authHeaders, tags: { endpoint: 'reserve' } },
  );
  reserveLatency.add(reserveResp.timings.duration);

  if (reserveResp.status === 409) {
    reserve409.add(1);
    errorRate.add(false);
    sleep(0.05);
    return;
  }
  if (reserveResp.status === 429) {
    reserve429.add(1);
    errorRate.add(false);
    const retryAfter = Number(reserveResp.headers['Retry-After'] || 1);
    check(reserveResp, { '429 includes Retry-After': () => retryAfter >= 1 });
    sleep(Math.min(retryAfter, 2));
    return;
  }
  if (reserveResp.status !== 201 && reserveResp.status !== 200) {
    reserveErrors.add(1);
    errorRate.add(true);
    return;
  }

  reserve201.add(1);
  errorRate.add(false);
  const reservationId = reserveResp.json('reservation_id');

  // Execute checkout with unique Idempotency-Key
  const chkResp = http.post(
    `${BASE_URL}/api/checkout`,
    JSON.stringify({ reservation_id: reservationId }),
    {
      headers: {
        ...authHeaders,
        'Idempotency-Key': `k6-chk-${reservationId}`,
      },
      tags: { endpoint: 'checkout' },
    },
  );
  if (chkResp.status !== 201 && chkResp.status !== 200) {
    errorRate.add(true);
    return;
  }
  checkoutCreated.add(1);
  const orderId = chkResp.json('id');

  // Poll order status allowing asynchronous signed payment webhook delay
  const deadline = Date.now() + WEBHOOK_POLL_TIMEOUT_SEC * 1000;
  let finalStatus = chkResp.json('status');
  while (Date.now() < deadline && !['CONFIRMED', 'CANCELLED', 'TIMED_OUT', 'REFUNDED'].includes(finalStatus)) {
    sleep(0.25);
    const pollResp = http.get(`${BASE_URL}/api/orders/${orderId}`, {
      headers: { Authorization: `Bearer ${user.token}` },
      tags: { endpoint: 'order_status' },
    });
    if (pollResp.status === 200) {
      finalStatus = pollResp.json('status');
    }
  }
  if (finalStatus === 'CONFIRMED') {
    ordersConfirmed.add(1);
  }
}

export function handleSummary(summary) {
  const confirmed = summary.metrics.orders_confirmed?.values?.count || 0;
  const reserved = summary.metrics.reserve_201_success?.values?.count || 0;
  const soldOut409 = summary.metrics.reserve_409_sold_out?.values?.count || 0;
  const shed429 = summary.metrics.reserve_429_load_shed?.values?.count || 0;
  const oversell = Math.max(0, Math.max(confirmed, reserved) - STOCK);
  oversellCount.add(oversell);

  const report = {
    base_url: BASE_URL,
    stock: STOCK,
    requests_per_second: summary.metrics.http_reqs?.values?.rate || 0,
    total_requests: summary.metrics.http_reqs?.values?.count || 0,
    p50_ms: summary.metrics.http_req_duration?.values?.med || 0,
    p95_ms: summary.metrics.http_req_duration?.values?.['p(95)'] || 0,
    p99_ms: summary.metrics.http_req_duration?.values?.['p(99)'] || 0,
    error_rate: summary.metrics.unexpected_http_error_rate?.values?.rate || 0,
    reserve_409_count: soldOut409,
    reserve_429_count: shed429,
    successful_reservations: reserved,
    confirmed_orders: confirmed,
    oversell_count: oversell,
  };

  return {
    'tests/load/results/k6-summary.json': JSON.stringify({ summary, report }, null, 2),
    stdout: `\n=== BLINKUT K6 SUMMARY ===\n${JSON.stringify(report, null, 2)}\n`,
  };
}
