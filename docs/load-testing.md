# Blinkut Flash Sale — Load Testing

## 1. k6 Load Test Script (Reproducible)
Script: [flash-sale.js](file:///d:/BlinkutFlashSale/tests/load/flash-sale.js)

What it verifies:
- Seeds inventory via `POST /api/eval/setup`
- Authenticates with returned Bearer JWTs
- Executes concurrent `POST /api/cart/reserve` (`201`, `409`, `429` + `Retry-After`)
- Executes `POST /api/checkout` with unique `Idempotency-Key`
- Polls `GET /api/orders/:id` handling async signed webhook delays
- Computes & asserts **`OVERSELL COUNT = 0`**
- Writes JSON summary to `tests/load/results/k6-summary.json`

### Run with local `k6` binary
```bash
k6 run -e BASE_URL=http://localhost:3000 -e STORE_ID=store-load-1 -e PRODUCT_ID=product-load-1 \
  -e STOCK=100 -e USERS=200 -e VUS=50 -e DURATION=20s tests/load/flash-sale.js
```

### Run with Docker (`grafana/k6`)
```bash
docker run --rm --network blinkut-flash-sale_blinkut \
  -v "${PWD}:/work" -w /work \
  -e BASE_URL=http://api-gateway:3000 \
  -e STORE_ID=store-k6-live -e PRODUCT_ID=product-k6-live \
  -e STOCK=100 -e USERS=200 -e VUS=40 -e DURATION=15s \
  grafana/k6 run tests/load/flash-sale.js
```

---

## 2. Actual Measured Results

### A. Live `grafana/k6` Run Against Full Docker Compose Stack (2026-12-24)
- **Target:** `http://api-gateway:3000` (all 7 NestJS services + PG 16 + Redis 7 + Redpanda v24.3.6 + Prometheus/Loki/Grafana/OTel Collector running in Docker Compose)
- **Raw saved output:** [k6-summary.json](file:///d:/BlinkutFlashSale/tests/load/results/k6-summary.json) (`58,924` bytes)

| Metric | Measured Value (Live Compose `grafana/k6`) |
| --- | --- |
| Stock seeded (`store-k6-live` / `product-k6-live`) | `100` |
| Virtual users / Duration | `40` VUs / `20s` total (`3s` ramp + `15s` sustain + `2s` ramp-down) |
| Total HTTP requests | `6,545` |
| Requests per second (RPS) | **`326.60`** |
| p50 latency | **`32.28 ms`** |
| p95 latency | **`105.05 ms`** |
| Unexpected HTTP error rate | **`0`** (`0%`) |
| `409 Conflict` (sold out) | `5,799` |
| `429 Too Many Requests` (load shed) | `0` |
| Successful reservations (`201`) | `100` |
| Confirmed orders (`GET /api/orders/:id`) | `100` |
| **Oversell count** | **`0`** |
| PostgreSQL post-run check (`inventory_items`) | `total_qty=100`, `available_qty=0`, `reserved_qty=0`, `confirmed_qty=100`, **`drift=0`** |
| Prometheus `inventory_oversell_count` | **`0`** |

### B. Live Public HTTPS `grafana/k6` Run Against GCP Deployment (`https://8.234.86.133.nip.io`, 2026-12-24)
- **Target:** `https://8.234.86.133.nip.io` (GCP Mumbai `e2-standard-2`, Docker Compose + Caddy TLS, client running from laptop over public internet)
- **Raw saved output:** [k6-remote-gcp-summary.json](file:///d:/BlinkutFlashSale/tests/load/results/k6-remote-gcp-summary.json)

| Metric | Measured Value (Public HTTPS GCP) |
| --- | --- |
| Stock seeded (`store-1` / `product-k6-cloud`) | `100` |
| Virtual users / Duration | `30` VUs / `26.7s` total |
| Total HTTP requests | `545` |
| Requests per second (RPS) | `20.38` *(WAN round-trip bound from laptop Wi-Fi)* |
| p50 latency | `720.63 ms` |
| p95 latency | `3757.78 ms` *(crossed `2000ms` WAN latency threshold due to laptop→GCP round-trips)* |
| Unexpected HTTP error rate | **`0`** (`0%`) |
| Successful reservations (`201`) | `100` |
| Confirmed orders (`GET /api/orders/:id`) | `100` |
| **Oversell count** | **`0`** |

### C. Earlier Local 4-Service + PG 18.3 HTTP Harness
- **Executed local HTTP load test:** [run-local-load-test.mjs](file:///d:/BlinkutFlashSale/scripts/run-local-load-test.mjs) ran against **4 real NestJS HTTP servers** (`api-gateway`, `inventory-service`, `checkout-service`, `payment-service`) + **3 real PostgreSQL 18.3 databases** (`inventory_db`, `checkout_db`, `payment_db`).
- Raw saved output: [local-node-load-summary.json](file:///d:/BlinkutFlashSale/tests/load/results/local-node-load-summary.json)

| Metric | Measured Value (Local 4-Service + PG 18.3) |
| --- | --- |
| Stock seeded | `100` |
| Reserve attempts (`concurrency=50`) | `400` |
| Total HTTP requests (reserve + checkout + signed webhook) | `600` |
| Elapsed duration | `4.309 s` |
| Requests per second (RPS) | `139.26` *(single local laptop process; not a prod cluster benchmark)* |
| p50 latency | `103.34 ms` |
| p95 latency | `738.2 ms` |
| p99 latency | `1450.77 ms` |
| Unexpected HTTP error rate | `0` (`0%`) |
| `409 Conflict` (sold out) | `300` |
| `429 Too Many Requests` (load shed) | `0` *(admission cap raised to 200 for this correctness pass)* |
| Successful reservations (`201`) | `100` |
| Confirmed orders (`GET /api/orders/:id`) | `100` |
| **Oversell count** | **`0`** |
| DB conservation & mismatch invariants | **`ok: true`** |

### Re-run Local Load Harness
```bash
# With TEST_INVENTORY_DATABASE_URL, TEST_CHECKOUT_DATABASE_URL, TEST_PAYMENT_DATABASE_URL set:
node scripts/run-local-load-test.mjs
```
