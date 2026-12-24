# Blinkut Flash Sale — Requirements Traceability Matrix

> **Updated Stage 10 Note on Requirement IDs (`M1–M7`, `G1–G2`, `Bonus`):**  
> This Stage 1 matrix preserves the original Section 1–17 grouping drafted before the authoritative Stage 10 labels were supplied. For the final requirement-by-requirement audit using the exact challenge labels (`M1` Architecture & contracts, `M2` Inventory correctness, `M3` Checkout saga & idempotency, `M4` Outbox/consumers/replay, `M5` Spike protection & caching, `M6` Load testing, `M7` Observability & AI Ops, `G1` Chaos testing, `G2` DLQ & replay tool, `Bonus`), see [final-acceptance-audit.md](final-acceptance-audit.md).

---

## 1. Environment Snapshot (Inspected 2026-12-21)

| Item | Observed State | Stage Impact |
| --- | --- | --- |
| Workspace (`d:\BlinkutFlashSale`) | Empty directory, no Git repo initialized | Greenfield monorepo scaffold in Stage 2 |
| `node` | `v26.13.0` | Pin explicit supported LTS version in Docker & `.nvmrc` (see ADR-015) |
| `npm` | `11.21.1` | Available locally |
| `pnpm` | Not installed (`corepack` missing) | Install `pnpm` locally or run bootstrap inside Node container before Stage 2 |
| `docker` / `docker compose` | `28.1.1` / `v2.35.1-desktop.1` | Installed; **Linux Engine daemon currently stopped** (must be started for Stage 2+ integration tests) |
| `k6` | Not installed locally | Run via `grafana/k6` container image or install binary for load-test stage |

---

## 2. Mandatory Requirements (`M1–M7`)

### M1 — Zero-Oversell Inventory Service & TTL Reservations
*Source: Master Prompt §§4, 5, 6*

| ID | Requirement | Proposed Service / Component | Proposed Implementation | Future Verification / Test | Status |
| --- | --- | --- | --- | --- | --- |
| M1.1 | `POST /api/cart/reserve` accepts `{ store_id, product_id, qty }` and returns `{ reservation_id }` with `201` (documented) | API Gateway → Inventory Service | NestJS controller + strict DTO validation (`qty` positive int), forwards with auth/user + correlation ID | Supertest contract test verifying exact field names, types, and `201` | PLANNED |
| M1.2 | Return `409 Conflict` when requested stock is sold out | Inventory Service | Atomic conditional SQL `UPDATE inventory_items ... WHERE available_qty >= $qty` returns 0 rows → `409` | Integration test: stock=1, 2nd reserve returns `409` | PLANNED |
| M1.3 | Return `429 Too Many Requests` with `Retry-After` header when admission control sheds load | API Gateway | Redis Lua token bucket / concurrency semaphore returns shed decision + computed `Retry-After` seconds | Supertest & k6 spike test verifying `429` + valid integer `Retry-After` header | PLANNED |
| M1.4 | Guarantee `confirmed_qty + active_reserved_qty <= total_qty` and `available_qty >= 0` under extreme concurrency | Inventory Service + `inventory_db` | PostgreSQL ACID tx with `CHECK` constraints (`available_qty >= 0`, `reserved_qty >= 0`, `confirmed_qty >= 0`, `available_qty + reserved_qty + confirmed_qty = total_qty`) and atomic conditional `UPDATE` | Concurrent Jest integration test (e.g., 200 parallel requests for 50 units) + k6 test asserting `OVERSELL COUNT = 0` | PLANNED |
| M1.5 | Implement reservation state machine: `ACTIVE → CONFIRMED`, `ACTIVE → RELEASED`, `ACTIVE → EXPIRED` (single transition from `ACTIVE`) | Inventory Service + `inventory_db` | Conditional update `WHERE id = $1 AND status = 'ACTIVE'` + DB `CHECK` constraint on valid status enum + `transitioned_at` | Unit + concurrency race tests (double confirm, double release, confirm-vs-expire) | PLANNED |
| M1.6 | TTL-based expiration releases reserved quantity **exactly once** | Inventory Service | Scheduled worker using `SELECT ... FROM reservations WHERE status='ACTIVE' AND expires_at <= now() FOR UPDATE SKIP LOCKED` + lazy expiry check on confirm/checkout read | Integration test with short TTL (e.g., 2s), two parallel sweepers, assert `reserved_qty` decremented once | PLANNED |
| M1.7 | No Redis-only locking and no in-memory arrays as source of truth | Inventory Service | PostgreSQL is sole transactional authority; Redis used only for admission/rate-limit/cache | Architecture & code review audit | PLANNED |

### M2 — Idempotent Checkout Saga & Order Lifecycle
*Source: Master Prompt §§4, 5, 7*

| ID | Requirement | Proposed Service / Component | Proposed Implementation | Future Verification / Test | Status |
| --- | --- | --- | --- | --- | --- |
| M2.1 | `POST /api/checkout` accepts `{ reservation_id }` with required `Idempotency-Key` header, returns `{ id, status, ... }` | API Gateway → Checkout Service | DTO + header validation (missing key → `400`), creates/returns order with stable JSON shape | Supertest contract test (happy path + missing header) | PLANNED |
| M2.2 | Repeated `POST /api/checkout` with same `Idempotency-Key` returns original result and never creates duplicate orders or charges | Checkout Service + `checkout_db` | `UNIQUE(user_id, idempotency_key)` constraint (or scoped global key with payload hash check — see Risk Register A-03); returns stored response for matching hash, `409`/`422` on hash mismatch | Parallel duplicate-key Supertest test (10 concurrent identical requests → 1 order row, 1 payment initiation) | PLANNED |
| M2.3 | Validate reservation before creating order (active, not expired, belongs to caller when auth enabled) | Checkout Service → Inventory Service | Synchronous internal call with service-to-service auth token + timeout + circuit breaker; checks `status='ACTIVE'` and `expires_at > now()` | Integration test: expired/released/foreign reservation rejected (`409`/`403`/`404`) | PLANNED |
| M2.4 | `GET /api/orders/:id` returns order status; reaches `CONFIRMED` once payment is verified **and** inventory is confirmed | API Gateway → Checkout Service | Reads authoritative state from `checkout_db`; documents all states & transitions | Integration & E2E test polling until `CONFIRMED` | PLANNED |
| M2.5 | Payment failure releases inventory via saga compensation | Checkout Service → Inventory Service | On `payment.failed` event/webhook, order transitions to `PAYMENT_FAILED` → releases reservation → `CANCELLED` | Integration test with mock payment forced failure verifying stock restored | PLANNED |
| M2.6 | Payment timeout safely reconciles and releases inventory per documented timeout policy | Checkout Service + Payment Service | Reconciliation worker queries Payment Service status using payment idempotency key; voids/refunds if pending-then-late-success, else releases inventory → `TIMED_OUT` | Integration test simulating dropped webhook / slow payment exceeding timeout | PLANNED |
| M2.7 | Late payment success after reservation expiry/release triggers safe refund/void compensation (never fulfills without inventory) | Checkout Service → Payment Service | If `inventory.confirm` fails (`EXPIRED`/`RELEASED`), order transitions to `COMPENSATING_REFUND` → Payment Service voids/refunds → `REFUNDED` | Deterministic race test: expire reservation before delivering `payment.succeeded` webhook | PLANNED |
| M2.8 | Consumer/process crash recovers without losing business state | Checkout Service + Workers | Durable PostgreSQL saga states + outbox/inbox + periodic reconciliation sweeper | Chaos test killing worker mid-saga and restarting, confirming eventual terminal state | PLANNED |

### M3 — Signed Payment Webhook & Mock Payment Provider
*Source: Master Prompt §§4, 7, 14*

| ID | Requirement | Proposed Service / Component | Proposed Implementation | Future Verification / Test | Status |
| --- | --- | --- | --- | --- | --- |
| M3.1 | Mock Payment Provider simulates configurable delay and occasional failures | Payment Service + `payment_db` | Env-configured latency (`min/max ms`), failure rate, timeout mode, deterministic test hooks; unique `payment_idempotency_key` | Integration tests for success, decline, delayed webhook, and duplicate initiation | PLANNED |
| M3.2 | `POST /api/payments/webhook` verifies `X-Signature: t=<unix seconds>,v1=<hex HMAC-SHA256>` computed over `"<t>.<raw body>"` | API Gateway (raw pass-through) → Payment Service / Webhook Handler | NestJS `rawBody: true` / raw buffer parser; computes HMAC-SHA256 using `process.env.PAYMENT_WEBHOOK_SECRET` (test value `whsec_aiopen_r2_test` supplied via env, never hardcoded for prod) | Supertest tests with valid signature, whitespace-altered JSON (proving raw body check), and wrong secret | PLANNED |
| M3.3 | Constant-time signature comparison (`crypto.timingSafeEqual`) | Payment Service | Decode hex to `Buffer`, check equal byte length, compare via `timingSafeEqual` | Unit test verifying invalid length/non-hex/mismatched sig safely returns `401` | PLANNED |
| M3.4 | Timestamp replay protection with configurable tolerance window | Payment Service | Validate `abs(now - t) <= WEBHOOK_REPLAY_WINDOW_SEC` (default `300s`) | Unit/Supertest test rejecting old (`t < now - window`) and far-future timestamps | PLANNED |
| M3.5 | Duplicate webhooks handled idempotently (no duplicate payment transition, no double inventory confirmation) | Payment Service + `payment_db` | `webhook_deliveries` table with `UNIQUE(provider_event_id)` (fallback composite hash key) + payment state machine conditional update | Supertest test replaying identical signed webhook 5× concurrently → 200 OK, 1 state transition, 1 outbox event | PLANNED |

### M4 — Event-Driven Backbone (Transactional Outbox & Idempotent Inbox)
*Source: Master Prompt §§2, 8*

| ID | Requirement | Proposed Service / Component | Proposed Implementation | Future Verification / Test | Status |
| --- | --- | --- | --- | --- | --- |
| M4.1 | Every state change emitting an event commits business state + outbox row in **one** PostgreSQL transaction | Inventory, Checkout, Payment Services | Shared `@blinkut/outbox` package writing `outbox_events` inside caller's DB `QueryRunner`/tx | Integration test injecting tx rollback → assert 0 rows in business table AND 0 in outbox | PLANNED |
| M4.2 | Event envelope includes `event_id`, `event_type`, `event_version`, `aggregate_id`, `aggregate_type`, `aggregate_version`, `occurred_at`, `correlation_id`, `trace_id`, `payload` | Shared `@blinkut/contracts` | Strict Zod/class-validator + JSON Schema / AsyncAPI definitions | Contract unit tests validating every emitted event against schema | PLANNED |
| M4.3 | Per-aggregate ordering for each `store_id:product_id` (and `order_id` / `payment_id`) even with concurrent outbox publishers | Outbox Publisher + Redpanda | Kafka partition key = `store_id:product_id` (for inventory/catalog events); publisher selects oldest unpublished row per aggregate (using `DISTINCT ON` + `pg_try_advisory_xact_lock` or `outbox_aggregates` head gate) with `acks=all` + `idempotent: true` | Integration test running 3 concurrent publishers against rapid stock mutations → assert strictly increasing `aggregate_version` received by consumer | PLANNED |
| M4.4 | Consumers use Inbox pattern (`processed_events`) and commit DB transaction **before** committing broker offset | Catalog, Checkout, Inventory, Notification Workers | KafkaJS `autoCommit: false`; insert `event_id` into `processed_events` (`ON CONFLICT DO NOTHING`) inside same tx as state mutation; commit offset only after tx succeeds | Integration test: duplicate event delivery = no-op; forced DB error before commit = message retried | PLANNED |
| M4.5 | Retry policy with exponential backoff + Dead-Letter Queue (`<topic>.dlq`) | Shared `@blinkut/messaging` | Bounded retries (e.g., 3 immediate/delayed retries), then publish envelope + error metadata to DLQ and increment `dlq_messages_total` | Integration test injecting poison-pill message → retries exhausted → lands in DLQ with metadata | PLANNED |
| M4.6 | Event replay support & projection rebuild | Messaging + Catalog Service | CLI/admin script to reset consumer offset or replay from Redpanda / outbox archive; Catalog rebuild from `catalog.stock-snapshots` + topic replay | Integration test wiping `catalog_db` read model → replaying events → matches authoritative inventory | PLANNED |
| M4.7 | At-least-once semantics honestly documented (no false "exactly-once" claims) | Docs & code | Documented in `docs/consistency-model.md`, `docs/architecture.md`, `docs/events.md` | Documentation review | PLANNED |

### M5 — Isolated CQRS Catalog Read Service & Redis Caching
*Source: Master Prompt §§4, 9*

| ID | Requirement | Proposed Service / Component | Proposed Implementation | Future Verification / Test | Status |
| --- | --- | --- | --- | --- | --- |
| M5.1 | `GET /api/stores/:storeId/products` served strictly from read model + Redis cache (no synchronous Inventory calls) | API Gateway → Catalog Service + `catalog_db` + Redis | Separate `catalog_db` projection updated via Redpanda inventory events; zero runtime HTTP dependency on Inventory Service | Fault-injection test: pause/stop Inventory Service and Redpanda → `GET /api/stores/:storeId/products` still returns `200` within SLO | PLANNED |
| M5.2 | Redis caching with appropriate TTL, event-based invalidation, and cache stampede protection | Catalog Service + Redis | Cache-aside key `catalog:store:{storeId}:products`, TTL (e.g., 30s), invalidated/updated on stock event, singleflight in-process coalescing + jittered TTL | Test asserting cache hit/miss metrics + invalidation on stock change + concurrent cold-cache coalescing | PLANNED |
| M5.3 | Version-aware projection updates (ignore stale/out-of-order events) | Catalog Service + `catalog_db` | `UPDATE catalog_products SET ... WHERE aggregate_version < $new_version` | Unit/integration test delivering v5 then v3 → state remains v5 | PLANNED |
| M5.4 | Replayable projection & documented rebuild strategy + event lag monitoring | Catalog Service | Rebuild command/endpoint (internal auth), Prometheus metric `catalog_projection_lag_seconds` and `consumer_lag` | Integration test rebuilding projection from scratch and verifying parity | PLANNED |
| M5.5 | Documented consistency model & expected staleness | Docs | `docs/consistency-model.md` specifies exact staleness budgets | Documentation review | PLANNED |

### M6 — Automated Evaluation Contract & Service Boundaries
*Source: Master Prompt §§2, 3, 5*

| ID | Requirement | Proposed Service / Component | Proposed Implementation | Future Verification / Test | Status |
| --- | --- | --- | --- | --- | --- |
| M6.1 | `POST /api/eval/setup` accepts `{ store_id, product_id, stock, users }`, returns `{ users: [{ id, token }] }` | API Gateway → Eval Coordinator (flag-gated) | Protected by `EVAL_MODE_ENABLED=true` (returns `404` when disabled) + optional `X-Eval-Secret` when configured; seeds store/product/stock via internal Inventory/Catalog hooks and mints valid JWTs for N users | Supertest: returns `404` when disabled; returns exact N usable tokens when enabled; repeated call deterministically resets state | PLANNED |
| M6.2 | Exact preservation of all evaluation hooks (`eval/setup`, `cart/reserve`, `checkout`, `orders/:id`, `payments/webhook`, `stores/:storeId/products`) | API Gateway + Services | Contract schemas frozen in `@blinkut/contracts`; OpenAPI spec generated and diff-checked in CI | Automated contract test suite | PLANNED |
| M6.3 | 7 clearly separated services with own DB ownership (no cross-service table writes/reads) | All Services | `gateway`, `catalog-service`, `inventory-service`, `checkout-service`, `payment-service`, `notification-worker`, `ai-ops-mcp`; separate Postgres DBs + separate DB roles per service | DB-level permission test proving `inventory_user` cannot read `checkout_db` and Docker Compose inspection | PLANNED |
| M6.4 | Fixed stack: Node LTS, strict TypeScript, NestJS, PostgreSQL, Redis, Redpanda, pnpm monorepo, Docker Compose, GitHub Actions CI | Repo & Infra | `tsconfig.base.json` (`strict: true`), pnpm workspaces, Compose stack, `.github/workflows/ci.yml` | CI pipeline build, lint, typecheck, unit, and integration tests | PLANNED |

### M7 — Security, Documentation & Load Testing (`k6`)
*Source: Master Prompt §§13, 14, 15, 16*

| ID | Requirement | Proposed Service / Component | Proposed Implementation | Future Verification / Test | Status |
| --- | --- | --- | --- | --- | --- |
| M7.1 | AuthN/AuthZ (user JWTs, internal service-to-service HMAC/Bearer token, eval flag gating) | API Gateway + Services | RS256/HS256 JWT verification (env secret), internal `X-Internal-Service-Token` / mTLS-ready middleware, ownership checks on orders/reservations | Security Supertest tests (missing/expired/wrong-user tokens rejected) | PLANNED |
| M7.2 | Request validation, input sanitization, safe errors, CORS, secure headers (`helmet`), secret redaction in logs | API Gateway + All Services | Global `ValidationPipe` (`whitelist`, `forbidNonWhitelisted`), Helmet, explicit CORS origins, structured error filter stripping stack traces, pino redaction list | Unit/Supertest fuzz & redaction verification | PLANNED |
| M7.3 | Zero secrets committed to source control | Repo | `.env.example` with placeholders only, `.gitignore` excluding `.env`, secret scan in CI | Git diff & CI check | PLANNED |
| M7.4 | k6 load test script: seeds via `/api/eval/setup`, concurrent reservations, checkout + delayed webhooks, verifies order statuses and asserts `OVERSELL COUNT = 0` | `tests/load/flash-sale.js` | Configurable `BASE_URL`, VUs, stock, users; outputs JSON summary + RPS, p50/p95/p99, error rate, reservations, confirmed orders, oversell count | Actual k6 execution against Compose stack + recorded real output | PLANNED |
| M7.5 | Complete documentation suite + OpenAPI + AsyncAPI/JSON Schema | `docs/` | All 13+ required docs created and maintained per stage | Documentation completeness audit | PLANNED |

---

## 3. Good-to-Have Requirements (`G1–G2`)

### G1 — Flash Sale Spike Protection & Waiting Room
*Source: Master Prompt §10*

| ID | Requirement | Proposed Service / Component | Proposed Implementation | Future Verification / Test | Status |
| --- | --- | --- | --- | --- | --- |
| G1.1 | API rate limiting (per-IP / per-user) | API Gateway + Redis | Redis Lua sliding-window/token-bucket limiter returning `429` + `Retry-After` | Burst test confirming excess requests shed with `Retry-After` | PLANNED |
| G1.2 | Redis-backed admission control & backpressure | API Gateway + Redis | Concurrent in-flight slot cap per hot `store_id:product_id` via Redis atomic lease counters with auto-expiry | Spike test verifying bounded concurrency reaching Inventory Service | PLANNED |
| G1.3 | Real waiting room with admission & release mechanism | API Gateway + Redis | Sorted-set FIFO queue (`wr:queue:{storeId}:{productId}`) + admission grant tokens (`wr:permit:{userId}`) promoted by background ticker; permit released on checkout completion/TTL expiry | Integration test filling active slots, verifying queuing, FIFO promotion on release, and permit expiry | PLANNED |
| G1.4 | Documented & testable admission policy for evaluation users | API Gateway | Configurable mode (`ADMISSION_MODE=strict|eval_bypass_waiting_room`): eval users still pass through concurrency/rate guards (configurable) so `429` + `Retry-After` remains testable without stalling single-shot eval scripts | Test verifying both strict waiting-room mode and eval-mode behavior | PLANNED |
| G1.5 | Graceful shutdown, `/health/live` and `/health/ready`, controlled degradation, cache protection | All Services | NestJS shutdown hooks, Kafka consumer pause/disconnect, HTTP drain, DB/Redis readiness checks | Signal (`SIGTERM`) shutdown test verifying zero dropped in-flight requests | PLANNED |

### G2 — Full Observability Stack
*Source: Master Prompt §11*

| ID | Requirement | Proposed Service / Component | Proposed Implementation | Future Verification / Test | Status |
| --- | --- | --- | --- | --- | --- |
| G2.1 | Structured JSON logs with correlation propagation (`correlation_id`, `trace_id`, `request_id`, `order_id`, `reservation_id`, `event_id`) | All Services + Loki | `nestjs-pino` with AsyncLocalStorage request context + HTTP header & Kafka header propagation | Log assertion test verifying IDs propagate Gateway → Checkout → Payment → Kafka → Notification | PLANNED |
| G2.2 | OpenTelemetry tracing across HTTP and Kafka | All Services + OTel Collector | `@opentelemetry/sdk-node` auto-instrumentation + manual spans around DB tx & saga steps | Trace continuity test verifying shared `trace_id` across services | PLANNED |
| G2.3 | Prometheus RED metrics + all required domain metrics | All Services + Prometheus | `prom-client` `/metrics` endpoint tracking rate, errors, duration, reservation success/fail, sold-out, active/expired reservations, confirmed orders, payment success/fail, duplicate webhooks, outbox lag, consumer lag, DLQ count, cache hit/miss, waiting-room length, `inventory_oversell_count` | Scrape verification confirming non-zero real metrics after load test | PLANNED |
| G2.4 | Provisioned Grafana dashboard using real collected metrics | `infra/grafana/` | JSON dashboard provisioned via Compose referencing exact Prometheus/Loki queries | Live verification screenshot/query output during observability stage | PLANNED |

---

## 4. Bonus Requirement (`B1`)

### B1 — AI Operations MCP Server (Evidence-First Incident Copilot)
*Source: Master Prompt §12*

| ID | Requirement | Proposed Service / Component | Proposed Implementation | Future Verification / Test | Status |
| --- | --- | --- | --- | --- | --- |
| B1.1 | MCP server exposing `query_metrics`, `search_logs`, `get_service_health`, `diagnose_incident`, `get_trace_by_correlation_id` | `services/ai-ops-mcp` | Official `@modelcontextprotocol/sdk` (stdio/SSE transport) backed by live Prometheus HTTP API, Loki LogQL API, and service `/health/ready` | Integration test invoking each MCP tool against populated Prometheus/Loki | PLANNED |
| B1.2 | Correlates checkout errors, latency, payment failures, inventory failures, Redis status, broker/consumer lag, outbox delays, traces | `services/ai-ops-mcp` | Deterministic correlation engine returning time range, real metric snapshots, log excerpts, top likely cause, alternatives, confidence/uncertainty, and next investigation steps | Fault-injection test (e.g., force payment failure spike) verifying diagnosis cites real matching metrics & log lines | PLANNED |
| B1.3 | Never fabricates metrics/logs/causes; works without an external LLM API | `services/ai-ops-mcp` | Rule-based evidence synthesizer by default; optional LLM summarization hook only when key is configured; returns explicit `insufficient_data` when backends are empty/down | Test with disconnected Loki/Prometheus verifying honest error/uncertainty report | PLANNED |

---

## 5. Cross-Cutting Notification & Documentation Checklist

| ID | Requirement | Proposed Component | Future Verification | Status |
| --- | --- | --- | --- | --- |
| X1 | Notification Worker consumes order/payment events idempotently via inbox pattern and simulates durable notification dispatch (`notification_db`) | `services/notification-worker` | Integration test: duplicate `order.confirmed` event → 1 notification row | PLANNED |
| X2 | OpenAPI 3.1 specs for all HTTP endpoints | `@nestjs/swagger` + `docs/openapi/` | Schema generation + validation script | PLANNED |
| X3 | AsyncAPI / JSON Schema specs for every domain event (all 12 required metadata fields) | `docs/events.md` + `docs/asyncapi.yaml` | Schema validation test in CI | PLANNED |
| X4 | Complete documentation set (`README.md`, `architecture.md`, `architecture-decisions.md`, `consistency-model.md`, `api-reference.md`, `events.md`, `saga.md`, `security.md`, `load-testing.md`, `observability.md`, `ai-ops.md`, `runbook.md`, `deployment.md`, `requirements-matrix.md`, `risk-register.md`) | `docs/` | Final Stage audit | PLANNED |
| X5 | Database migrations (never manual schema edits) | Each service's `migrations/` | Fresh DB boot test + rollback/re-apply test | PLANNED |
| X6 | Notification Worker, Inventory, Checkout, Payment, Catalog all have isolated health & graceful shutdown | All Services | Compose healthcheck + SIGTERM test | PLANNED |
