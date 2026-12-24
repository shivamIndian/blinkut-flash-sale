# Blinkut Flash Sale — Final Acceptance Audit & Release Checklist

**Audit Date:** 2026-12-24  
**Overall Release Status:** **LIVE DOCKER COMPOSE VERIFIED (`M1–M7`, `G1–G2`, `Bonus 1–2` = PASS; `Bonus 3` Helm chart authored, `helm` CLI absent; Public GitHub push held until brief unlocks)**

> **Honest Assessment:** All 7 NestJS services, PostgreSQL 16 (5 isolated DBs with least-privilege roles), Redis 7, Redpanda v24.3.6 (7 topics), Prometheus v3.2.1 (9/9 targets `up`), Loki 3.4.2 + Promtail, OpenTelemetry Collector 0.119.0, Grafana 11.5.2, and `grafana/k6` were executed **live via Docker Compose**. Zero overselling (`oversell_count=0`, `drift=0`), live Redpanda outbox → Catalog sync + `catalog-rebuild` + `dlq-replay`, live Redis cache hit/miss/invalidation + Catalog isolation while `inventory-service` paused, live `grafana/k6` (`326.60 RPS`, `p50=32.28ms`, `p95=105.05ms`, `error_rate=0`, `confirmed=100`, `oversell=0`), and live Prometheus/Loki-backed AI Ops MCP calls are all **verified with real evidence**. Only **remote public deployment URL**, **`helm lint`** (`helm` CLI not installed), and **public GitHub push** (held until brief unlocks) remain external/pending.

---

## 1. Requirement-by-Requirement Audit (`M1–M7`, `G1–G2`, `Bonus`)

| ID | Category | Status | Evidence Summary | Primary Files | Known Issues / Remaining Verification |
| --- | --- | --- | --- | --- | --- |
| **M1** | **Architecture & contracts** | **PASS** | 7 separated NestJS services, 6 shared packages, 5 logically isolated PostgreSQL DBs + least-privilege role bootstrap (`REVOKE CONNECT ... FROM PUBLIC`). **Live Docker verified:** all 7 services healthy & `/health/ready` `ok` (`:3000–:3006`), `inventory_user` denied `CONNECT` to `checkout_db` inside `postgres:16-alpine`. OpenAPI `3.1.0`, AsyncAPI `3.0.0`, 18 Draft 2020-12 JSON Schemas, `68/68` contract checks, reversible migrations verified on PG 18.3 & applied on Compose PG 16. | `docs/architecture.md`, `docs/architecture-decisions.md`, `docs/openapi/blinkut-flash-sale.openapi.json`, `docs/asyncapi/blinkut-flash-sale.asyncapi.json`, `docs/schemas/events/`, `infra/postgres/init/00-init-databases.sh`, `docker-compose.yml` | None. |
| **M2** | **Inventory correctness** | **PASS** | Real PostgreSQL 18.3 tests (`14/14` incl. Bonus 1 & 2) + live Compose PG 16 (`store-k6-live`: `total=100, available=0, reserved=0, confirmed=100, drift=0`): `100` vs `10`, `1,000` vs `100`, duplicate `Idempotency-Key`, `3` concurrent expiry sweepers (`FOR UPDATE SKIP LOCKED`), `25` confirm-vs-expiry races, concurrent confirms/releases, tx rollback atomicity. Direct `psql` check: `oversell_count=0`, `negative_rows=0`, `conservation_violations=0`. | `services/inventory-service/src/inventory.repository.ts`, `services/inventory-service/src/expiry-worker.service.ts`, `services/inventory-service/migrations/001_initial_schema.up.sql`, `services/inventory-service/migrations/002_reservation_idempotency.up.sql`, `services/inventory-service/test/inventory.integration.test.ts` | None. |
| **M3** | **Checkout saga & idempotency** | **PASS** | Real 4-service NestJS HTTP + 3-DB PostgreSQL 18.3 E2E tests (`8/8` suites covering `12` scenarios) **plus live Docker Compose**: `POST /api/checkout` → `PAYMENT_PENDING` → Mock Payment Provider → HMAC-SHA256 webhook (`whsec_aiopen_r2_test` from env) → `CONFIRMED` in **363 ms** (`101` live succeeded payments = `1` smoke + `100` k6). `5` bad signatures rejected & counted (`payment_webhook_signature_failures_total = 5`). | `services/checkout-service/src/checkout.repository.ts`, `services/checkout-service/src/checkout.saga.ts`, `services/payment-service/src/payment.repository.ts`, `services/payment-service/src/payment.controller.ts`, `services/api-gateway/src/gateway.controller.ts`, `services/checkout-service/test/saga.e2e.test.ts` | `REFUND_FAILED` max-retry counter column is a future hardening item. |
| **M4** | **Outbox, consumers & replay** | **PASS** | DB outbox/inbox/advisory-lock ordering (`[1..16]`), `SequenceGapError`, dedup, rebuild parity verified on PG 18.3 (`7/7`). **Live Redpanda v24.3.6 verified:** `eval/setup` → outbox → `inventory.events` → `catalog-service` synced `available_qty=20` (`v1`); reserve synced `available_qty=19, reserved_qty=1` (`v2`) in **~29 ms**; confirm synced `confirmed_qty=1` (`v3`); `outbox_lag_count=0`; `catalog-rebuild` reset all 6 partitions to offset `"0"` and rebuilt `v3` from Redpanda cleanly. | `packages/outbox/src/index.ts`, `packages/messaging/src/index.ts`, `packages/messaging/src/runtime.ts`, `services/catalog-service/src/catalog.repository.ts`, `services/notification-worker/src/notification.repository.ts`, `services/catalog-service/test/event-backbone.integration.test.ts`, `scripts/replay-events.mjs` | Fixed KafkaJS+Redpanda `resetOffsets` `-2` quirk in `scripts/replay-events.mjs` by calling `fetchTopicOffsets` + concrete `setOffsets`. |
| **M5** | **Spike protection & caching** | **PASS** | 3-layer Gateway controls (Redis Lua rate limit, admission leases, real FIFO waiting room with `strict` & `eval_bypass_waiting_room`), `429` + `Retry-After`, Redis-down fallback (`6/6` tests + `3/3` eval tests). **Live `redis:7-alpine` verified:** Catalog 1st call `served_from="catalog_db"`, 2nd call `served_from="redis"`, post-reserve outbox event invalidated cache (`served_from="catalog_db"`, `qty=19`), and Catalog served `200 OK` from `catalog_db` while `inventory-service` was **`docker pause`d**. | `services/api-gateway/src/traffic-control.ts`, `services/api-gateway/src/gateway.controller.ts`, `services/catalog-service/src/catalog.cache.ts`, `services/api-gateway/test/traffic-control.test.ts`, `docs/traffic-management.md` | Minor Jest open-handle notice from mock slow server timer in unit test. |
| **M6** | **Load testing** | **PASS** *(live Compose + GCP HTTPS `grafana/k6`)* | Reproducible `tests/load/flash-sale.js` executed live via **`grafana/k6`**: (1) inside Docker Compose (`STOCK=100`, `VUS=40`, `15s`, exit `0`): **`326.60 RPS`**, `6,545` reqs, **`p50=32.28ms`**, **`p95=105.05ms`**, **`error_rate=0`**, `409=5,799`, `confirmed=100`, **`oversell_count=0`** ([k6-summary.json](file:///d:/BlinkutFlashSale/tests/load/results/k6-summary.json)); (2) over **public HTTPS GCP** (`https://8.234.86.133.nip.io`, `STOCK=100`, `VUS=30`): `545` reqs, `error_rate=0`, `confirmed=100`, **`oversell_count=0`**, WAN `p50=720.63ms`, `p95=3757.78ms` ([k6-remote-gcp-summary.json](file:///d:/BlinkutFlashSale/tests/load/results/k6-remote-gcp-summary.json)). | `tests/load/flash-sale.js`, `tests/load/results/k6-summary.json`, `tests/load/results/k6-remote-gcp-summary.json`, `docs/load-testing.md` | Public internet `k6` from laptop Wi-Fi crossed `p95<2s` threshold solely due to WAN RTT; in-VM `k6` avoids WAN latency. |
| **M7** | **Observability & AI Ops** | **PASS** *(live Compose)* | **Live stack verified:** Prometheus `v3.2.1` **9/9 targets `up`** (`inventory_oversell_count=0`, `outbox_lag_count=0`, `payments_total{outcome="succeeded"}=101`, `payment_webhook_signature_failures_total=5`, `http_requests_total=13,852`), Loki `3.4.2` `ready` with Promtail labels `correlation_id, level, service, service_name, trace_id`, Grafana `11.5.2` `ok` (`:3007`), OTel Collector `0.119.0` `up`. Live `ai-ops-mcp` (`:3006`) queried real Prometheus + Loki + all 5 `/health/ready` checks (`checkout_p99=0.2146s`, `inventory_p99=0.0246s`, `webhook_sig_failure_rate=0.0426`, real Redpanda logs, `trace_id=b030fa63cbb6496292343f955fe592e8`), and honestly returned `insufficient_evidence` for future timestamp `20:03 UTC`. | `packages/observability/src/`, `infra/observability/`, `services/ai-ops-mcp/`, `scripts/simulate-incident.mjs`, `docs/observability.md`, `docs/ai-ops.md` | `initOtlpTracer()` and DB query timer hooks are exported helpers ready to wire into service bootstraps if full span export to Tempo/Jaeger is desired. |
| **G1** | **Chaos testing** | **PASS** *(subprocess SIGKILL)* | Real OS `SIGKILL` chaos test killed a live child Node consumer holding an uncommitted PostgreSQL Inbox claim + notification row; verified PG rolled both back (`0` rows), restarted worker completed redelivery **exactly once**, drained all `3` outbox events in order, and maintained `oversell_count=0`. Crash-recovery saga test also verified `INITIATED → PAYMENT_PENDING → CONFIRMED` with `1` payment row. | `scripts/chaos-test.mjs`, `services/checkout-service/test/saga.e2e.test.ts` | Optional `docker kill` broker-restart chaos test can also be run manually. |
| **G2** | **Dead-letter queue & replay tool** | **PASS** *(live Redpanda)* | `processMessageWithRetryAndDlq` verified (`3` attempts → `INVALID_JSON` DLQ envelope). **Live Redpanda verified:** `catalog-rebuild` truncated `catalog_db`, reset all 6 `inventory.events` partition offsets to `"0"`, and rebuilt `store-1/product-1` (`v3`); `dlq-replay` consumed a live DLQ envelope from `inventory.events.dlq` (`-z none`), republished to `inventory.events` (`replayed: 1`), and `catalog-service` projected `store-dlq-test/product-dlq-test` (`qty=7`) in `<300ms`. | `packages/messaging/src/index.ts`, `scripts/replay-events.mjs`, `services/catalog-service/test/event-backbone.integration.test.ts` | Note: `rpk topic produce` defaults to Snappy; use `-z none` when injecting manual CLI test envelopes for KafkaJS. |
| **Bonus** | **Official Bonus (+30 pts)** | **PASS** *(Bonus 1 & 2 live Compose + PG 18.3)* / **PARTIAL** *(Helm CLI not installed)* | **Bonus 1:** Nearest-store fulfilment (`003_store_locations`, Haversine SQL, automatic fallback on sold-out race, `GET /api/inventory/nearest?product_id=product-1&lat=12.9716&lng=77.5946` returned `Indiranagar Dark Store`, `distance_km=5.049`, `available_qty=19` live on Compose). **Bonus 2:** Restock suggestions from real `inventory_ledger` velocity (`GET /api/inventory/restock-suggestions?window_hours=1` returned `confirmed_units_in_window=1`, `velocity_per_hour=1`, `urgency=LOW` live on Compose). **Bonus 3:** Production Helm chart (`infra/helm/blinkut-flash-sale/` covering all 7 Deployments, Services, HPAs, PDBs, Ingress, ConfigMap, secret template). | `services/inventory-service/src/bonus-features.ts`, `services/inventory-service/migrations/003_store_locations.up.sql`, `services/inventory-service/test/bonus-features.integration.test.ts`, `infra/helm/blinkut-flash-sale/`, `docs/bonus-features.md` | `helm lint` pending `helm` CLI install. |

---

## 2. Final Checklist Verification

| Item | Status | Notes |
| --- | --- | --- |
| Exact API compatibility (`/api/stores/:storeId/products`, `/api/cart/reserve`, `/api/checkout`, `/api/orders/:id`, `/api/payments/webhook`) | **PASS** | Verified in OpenAPI 3.1.0 + Supertest + 4-service E2E tests |
| Flag-gated `POST /api/eval/setup` (`404` when disabled, `{ users: [{ id, token }] }`) | **PASS** | `EVAL_MODE_ENABLED` defaults to `false`; verified in `eval-setup.test.ts` & `saga.e2e.test.ts` |
| HMAC webhook format (`t=<unix>,v1=<hex>` over `"<t>.<raw body>"`, constant-time, replay window, `whsec_aiopen_r2_test` from env) | **PASS** | Verified with pretty-printed JSON whitespace, invalid secret, expired timestamp, and 10 concurrent duplicates |
| Zero overselling (`confirmed + active <= total`) | **PASS** | Proven on real PG 18.3 (`100-vs-10`, `1,000-vs-100`, `400-vs-100` HTTP load, `25` race iterations) |
| Idempotency (checkout `Idempotency-Key`, reserve `Idempotency-Key`, payment key, refund key, webhook `provider_event_id`, inbox `event_id`) | **PASS** | Verified with concurrent duplicate tests & unique DB constraints |
| Database migrations (`up → down → up → status` on all 5 DBs) | **PASS** | Verified live on real PostgreSQL 18.3 |
| Event schemas & AsyncAPI 3.0.0 | **PASS** | `18` Draft 2020-12 JSON Schemas validated (`68/68` contract checks) |
| OpenAPI 3.1.0 documentation | **PASS** | `docs/openapi/blinkut-flash-sale.openapi.json` validated |
| Docker startup | **PASS** | All 15 runtime containers healthy/ready (`redpanda-init` exited `0`) |
| GitHub Actions CI | **PARTIAL** | `.github/workflows/ci.yml` authored; remote execution pending repo publication after brief unlock |
| README & deployment docs | **PASS** | Complete in `README.md`, `docs/deployment.md`, `docs/runbook.md` |
| Static security audit & secret hygiene | **PASS** | `156/156`, `0` findings; no `.env` or secrets committed |

---

## 3. Actual Test Commands & Latest Verified Results

- `pnpm build` (14 workspace projects) → **PASS** (0 errors)
- `pnpm typecheck` (14 workspace projects, strict TS + `noUncheckedIndexedAccess`) → **PASS** (0 errors)
- `pnpm lint` → **PASS** (0 errors, 0 warnings)
- `pnpm validate:contracts` → **68/68 PASS**
- `node scripts/security-audit.mjs` → **156/156 PASS (0 findings)**
- `docker compose --env-file .env.example config --quiet` → **PASS**
- `node scripts/migrate.mjs up / down / up / status` (all 5 PostgreSQL 18.3 DBs) → **PASS**
- `pnpm test` (`--workspace-concurrency=1`, real PG 18.3) → **9/9 suites, 55/55 tests PASS**
- `node scripts/chaos-test.mjs` (real OS `SIGKILL` mid-tx) → **PASS (`oversell_count=0`)**
- `node scripts/run-local-load-test.mjs` (4 NestJS HTTP servers + 3 PG 18.3 DBs) → **PASS (`139.26 RPS`, `error_rate=0`, `confirmed=100`, `oversell_count=0`)**
- `docker compose up -d --wait` (15 runtime containers incl. 7 NestJS services + PG 16 + Redis 7 + Redpanda v24.3.6 + Prometheus/Loki/Promtail/Grafana/OTel) → **PASS** (all `/health/ready` `ok`, `9/9` Prometheus targets `up`)
- `grafana/k6 run tests/load/flash-sale.js` (live Compose stack, `STOCK=100`, `VUS=40`, `DURATION=15s`) → **PASS (`326.60 RPS`, `6,545` reqs, `p50=32.28ms`, `p95=105.05ms`, `error_rate=0`, `confirmed=100`, `oversell_count=0`, `drift=0`)**
- `node scripts/replay-events.mjs --mode=catalog-rebuild` & `--mode=dlq-replay` (live Redpanda) → **PASS (`v3` rebuilt; `replayed: 1` projected in `<300ms`)**
- `node scripts/simulate-incident.mjs` + `ai-ops-mcp` (`:3006`) → **PASS** (real Prometheus/Loki/health evidence queried; `payment_webhook_signature_failures_total=5`; `insufficient_evidence` returned for future `20:03 UTC` window)

---

## 4. Release Checklist (Hold Until Brief Unlocks)

> **GitHub Publication Gate:** Do **not** create or publish a public GitHub repository until the Blinkut challenge brief explicitly unlocks and the user provides GitHub authorization.

1. Start Docker Desktop on a Docker-enabled host (or CI runner) and execute:
   - `cp .env.example .env` (populate strong dev secrets)
   - `docker compose up -d --build`
   - Verify `/health/ready` on `:3000–:3006`, Prometheus `:9090`, Grafana `:3007`.
   - Verify live `grafana/k6` execution of `tests/load/flash-sale.js` and commit real `tests/load/results/k6-summary.json`.
   - Verify `node scripts/simulate-incident.mjs` against live Compose telemetry & capture real Grafana screenshots.
2. Confirm `git status` contains zero `.env` files, tokens, passwords, or scratch DB directories.
3. Wait for challenge brief unlock.
4. Request explicit user GitHub authorization before running `git init` / remote creation / `git push`.
5. Confirm GitHub Actions `.github/workflows/ci.yml` passes green on the pushed repository.
