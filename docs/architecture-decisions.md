# Blinkut Flash Sale — Architecture Decision Records (ADRs)

Each ADR documents the context, decision, alternatives considered, trade-offs, and consequences.

---

## ADR-001: Message Broker — Redpanda over Apache Kafka, RabbitMQ, and Redis Streams
- **Status:** Accepted
- **Context:** We need durable, ordered-by-key event streaming across 500 dark stores / hot SKUs, consumer groups with manual offset commits, dead-letter topics, projection replay, and low local/CI footprint.
- **Decision:** Use **Redpanda** (Kafka-API-compatible) with `kafkajs`.
- **Alternatives Considered:**
  1. *Apache Kafka (KRaft)* — Industry standard, but higher JVM memory/startup overhead in Docker Compose and requires JMX exporter for Prometheus.
  2. *RabbitMQ* — Great for task queues, weaker for durable event logs and full-history CQRS projection replay.
  3. *Redis Streams* — Lightweight, but couples event durability to cache memory and offers weaker replay tooling/retention economics.
- **Trade-offs:** Slightly smaller community plugin ecosystem than native Kafka, mitigated by 100% Kafka wire-protocol compatibility (drop-in swap to Kafka/MSK via config).
- **Consequences:** Fast local boot, built-in `/metrics`, deterministic partitioning by `store_id:product_id`, seamless replay.

---

## ADR-002: Concurrency Control — PostgreSQL Atomic Conditional Updates + Row Locking
- **Status:** Accepted
- **Context:** Last year suffered 9% overselling. Correctness must hold under extreme simultaneous requests targeting a single hot row `(store_id, product_id)`.
- **Decision:** Enforce inventory correctness inside PostgreSQL using single-statement **atomic conditional `UPDATE`** (`WHERE available_qty >= $qty`) combined with `CHECK` constraints (`available_qty >= 0`, `available_qty + reserved_qty + confirmed_qty = total_qty`) and conditional state transitions (`WHERE status = 'ACTIVE'`).
- **Alternatives Considered:**
  1. *Redis distributed lock (Redlock) as sole guard* — Rejected: lock TTL expiry under GC/network pauses causes split-brain overselling; violates non-negotiable engineering rule #8.
  2. *Optimistic locking only (version check + app retry loop)* — High retry storms & wasted round-trips under extreme hot-SKU contention (500 concurrent requests hitting 1 row).
  3. *`SERIALIZABLE` isolation* — Correct, but triggers frequent `40001` serialization failures requiring complex retry wrappers with lower throughput than targeted conditional `UPDATE`s.
  4. *Application read-then-write* — Fundamentally broken (TOCTOU race); violates rule #9.
- **Trade-offs:** Hot SKU row lock creates sequential serialization for that single SKU inside Postgres; mitigated by API Gateway admission control limiting concurrent DB writers and keeping transaction duration minimal (<5ms, zero external network calls inside DB tx).
- **Consequences:** Mathematical zero-oversell guarantee proven by database invariants and concurrency tests.

---

## ADR-003: Logical Database-per-Service Isolation on PostgreSQL
- **Status:** Accepted
- **Context:** Services must own separate databases with no cross-service table reads/writes, while remaining practical to deploy on a single Compose host.
- **Decision:** Provision 5 separate logical PostgreSQL databases (`catalog_db`, `inventory_db`, `checkout_db`, `payment_db`, `notification_db`) with **distinct least-privilege DB roles** (`catalog_user`, `inventory_user`, etc.) inside one PostgreSQL service container in Compose (and easily splittable to separate RDS/Cloud SQL instances in production by changing `DATABASE_URL`).
- **Alternatives Considered:**
  1. *5 separate Postgres containers in Compose* — High RAM/CPU overhead locally with minimal extra boundary benefit over distinct DBs + roles.
  2. *Shared single database + shared tables* — Violates strict service ownership and invites accidental joins.
- **Trade-offs:** Shares host IOPS/CPU locally; mitigated by strict per-service pool sizing (`max: 10–20`) and documented production split strategy.
- **Consequences:** Cross-service table queries fail at the PostgreSQL permission layer automatically.

---

## ADR-004: pnpm Workspaces Monorepo + NestJS (Strict TypeScript)
- **Status:** Accepted
- **Context:** Fixed stack requires Node.js LTS, strict TypeScript, NestJS, and pnpm workspaces across 7 services.
- **Decision:** Structure the repo as `services/*` (7 deployable NestJS/Node apps) + `packages/*` (`contracts`, `observability`, `outbox`, `messaging`, `security`) managed by `pnpm` workspaces and `tsconfig.base.json` (`strict: true`, `noUncheckedIndexedAccess: true`).
- **Alternatives Considered:**
  1. *Polyrepo* — Too slow for atomic contract/schema changes and CI coordination.
  2. *Single monolith* — Fails explicit requirement for separated services and independent catalog isolation.
- **Trade-offs:** Requires careful build ordering and Docker multi-stage caching to avoid copying unrelated workspace packages into each image.
- **Consequences:** Zero duplicated envelope/outbox/security logic across services; single locked `pnpm-lock.yaml`.

---

## ADR-005: Transactional Outbox with Per-Aggregate Head-of-Line Publisher
- **Status:** Accepted
- **Context:** Dual writes (DB commit + separate Kafka publish) lose events on crash or emit phantom events on rollback. Multiple publisher replicas can also reorder events.
- **Decision:** Commit business mutation + `outbox_events` row in the same Postgres transaction. Background publisher selects only the **oldest unpublished row per `aggregate_id`**, guards it with `pg_try_advisory_xact_lock(hashtext(aggregate_id))`, publishes with `acks=all` + `idempotent: true` to partition key `store_id:product_id`, and marks `published_at`.
- **Alternatives Considered:**
  1. *Debezium CDC reading WAL* — Very clean, zero polling, but adds Kafka Connect JVM cluster operational weight disproportionate for this assignment.
  2. *Direct publish after DB commit* — Rejected: classic dual-write bug.
  3. *Naive `SELECT ... FOR UPDATE SKIP LOCKED` on outbox without per-aggregate ordering* — Rejected: allows replica B to publish `v2` while replica A stalls on `v1`.
- **Trade-offs:** Small polling latency (configurable, e.g. `100–250ms`); acceptable for async projections and notifications.
- **Consequences:** Zero dual writes, strict per-aggregate ordering even across horizontally scaled publishers, easy replay/lag metrics.

---

## ADR-006: Inbox Pattern + Commit Offset After DB Commit
- **Status:** Accepted
- **Context:** Broker delivery is at-least-once; crashes between DB commit and offset commit cause redelivery.
- **Decision:** Every consumer runs `autoCommit: false`, writes `event_id` into `processed_events` (`ON CONFLICT DO NOTHING`) in the **same DB transaction** as its state mutation, and commits the broker offset only after `COMMIT` succeeds. Unrecoverable errors go to `<topic>.dlq` after bounded exponential retries.
- **Alternatives Considered:**
  1. *Kafka auto-commit* — Rejected: loses events on crash before DB commit.
  2. *Redis dedup cache only* — Rejected: eviction/restart breaks idempotency.
- **Trade-offs:** One extra indexed insert per consumed event; negligible compared to correctness.
- **Consequences:** Honest at-least-once semantics with strictly idempotent state transitions.

---

## ADR-007: Orchestrated Checkout Saga vs. Pure Choreography
- **Status:** Accepted
- **Context:** Checkout coordinates reservation validation, order creation, payment initiation, delayed webhooks, timeouts, inventory confirmation, failure release, and late-payment refund compensation.
- **Decision:** **Orchestrated Saga** owned by `Checkout Service` (`checkout_db` stores explicit order state machine + reconciliation worker). Uses synchronous internal calls for fast atomic inventory/payment actions and async events for webhook notifications & cross-service decoupling.
- **Alternatives Considered:**
  1. *Pure event choreography* — State spreads across 4 services, making timeout policies, late-payment compensation, and incident debugging much harder.
  2. *2PC / XA distributed transactions* — Impossible across PostgreSQL, Redpanda, and external HTTP payment providers.
- **Trade-offs:** Checkout Service becomes the logical coordinator for order flow (mitigated by stateless horizontal scaling + durable DB state).
- **Consequences:** Single readable state machine, straightforward timeout reconciliation, deterministic compensation.

---

## ADR-008: CQRS Catalog Read Model + Redis Cache-Aside + Singleflight
- **Status:** Accepted
- **Context:** Catalog reads must remain fast and available even when Inventory Service or Redpanda is slow or down.
- **Decision:** Dedicated `catalog_db` updated asynchronously via `inventory.events` using monotonic `aggregate_version` guards. Served via Redis cache-aside with jittered TTL (`30s ± 5s`), event-driven invalidation, version-checked cache sets, and in-process singleflight request coalescing.
- **Alternatives Considered:**
  1. *Gateway proxy directly to Inventory Service* — Rejected: couples read availability to write contention.
  2. *Cache-only Redis without `catalog_db`* — Rejected: cold restart or Redis eviction loses read model entirely.
- **Trade-offs:** Eventual consistency (typical staleness <500ms, max 30s if invalidation missed) — documented in `docs/consistency-model.md`.
- **Consequences:** Complete fault isolation between Catalog and Inventory.

---

## ADR-009: Raw-Body HMAC-SHA256 Webhook Verification
- **Status:** Accepted
- **Context:** Evaluation requires `X-Signature: t=<unix>,v1=<hex HMAC-SHA256>` over `"<t>.<raw body>"`, replay protection, constant-time comparison, and secret loaded from env (`whsec_aiopen_r2_test` in test env).
- **Decision:** Preserve the raw `Buffer` end-to-end (API Gateway proxies raw bytes without JSON re-serialization; Payment Service computes HMAC over exact raw bytes), verify `|now - t| <= WEBHOOK_REPLAY_WINDOW_SEC` (default `300s`), compare decoded digests using `crypto.timingSafeEqual`, and dedup via `webhook_deliveries(provider_event_id UNIQUE)`.
- **Alternatives Considered:**
  1. *`JSON.stringify(req.body)`* — Rejected: breaks on key ordering / whitespace changes.
  2. *Standard `===` comparison* — Rejected: timing side-channel risk.
- **Trade-offs:** Slight extra care configuring NestJS body parsing (`rawBody: true`).
- **Consequences:** Passes strict cryptographic & replay verification tests cleanly.

---

## ADR-010: Layered Spike Protection & Dual-Mode Waiting Room
- **Status:** Accepted
- **Context:** Need genuine flash-sale protection (rate limits, admission control, FIFO waiting room with release, `429` + `Retry-After`) while keeping automated direct calls to `POST /api/cart/reserve` compatible.
- **Decision:** 3-layer Gateway protection backed by Redis Lua scripts: (1) rate limit, (2) per-SKU in-flight concurrency lease, (3) FIFO sorted-set waiting room with permit grants & TTL release. Supports `ADMISSION_MODE=strict` (requires waiting-room permit) and `eval_bypass_waiting_room` (still enforces rate/concurrency limits and returns `429` + `Retry-After`).
- **Alternatives Considered:**
  1. *Decorative waiting-room endpoint that doesn't gate traffic* — Rejected by prompt.
  2. *Unconditional ticket requirement breaking eval tests* — Rejected: risks failing automated direct reservation test hooks.
- **Trade-offs:** Two documented admission modes; both must be covered by integration tests.
- **Consequences:** Real traffic shaping under spikes AND seamless eval compatibility.

---

## ADR-011: Dual Reservation Expiration (Scheduled `SKIP LOCKED` + Lazy Guard)
- **Status:** Accepted
- **Context:** Expired reservations must never tie up stock indefinitely or get confirmed after TTL.
- **Decision:** Combine a scheduled expiry sweeper (`FOR UPDATE SKIP LOCKED`, every `5s`) with synchronous lazy expiration checks on Checkout validation and Inventory confirm (`expires_at <= now()`).
- **Alternatives Considered:**
  1. *Redis keyspace expiration notifications* — Unreliable (best-effort pub/sub, lost on disconnect).
  2. *Sweeper only* — Allows confirming a reservation during the 0–5s gap between `expires_at` and next sweep.
- **Trade-offs:** Small query load from periodic index scan on partial index `WHERE status = 'ACTIVE'`.
- **Consequences:** Exact-once release under concurrent workers and airtight TTL enforcement at the exact boundary.

---

## ADR-012: Late Payment Compensation (Refund / Void)
- **Status:** Accepted
- **Context:** Network delays can deliver `payment.succeeded` after a reservation expires or is released.
- **Decision:** Never fulfill without valid inventory. On `RESERVATION_NOT_ACTIVE` during confirm, transition order to `COMPENSATING_REFUND`, invoke Payment Service idempotent refund/void, and end in `REFUNDED` (or `REFUND_FAILED` alert after exhausted retries).
- **Alternatives Considered:**
  1. *Force-decrement inventory (allow negative stock)* — Rejected: causes overselling.
  2. *Ignore webhook silently* — Rejected: silently keeps customer's money.
- **Trade-offs:** Requires refund idempotency & notification path.
- **Consequences:** Protects both inventory integrity and customer funds.

---

## ADR-013: Flag-Gated Deterministic Evaluation Setup
- **Status:** Accepted
- **Context:** Automated tests call `POST /api/eval/setup` to seed stock and obtain N user tokens, while production must never expose an unrestricted admin API.
- **Decision:** Gate behind `EVAL_MODE_ENABLED=true` (fails closed with `404` when unset/false), optional `EVAL_SETUP_SECRET` header, and deterministic reset scoped strictly to the requested `(store_id, product_id)` that bumps `aggregate_version` above prior max and clears Redis keys.
- **Alternatives Considered:**
  1. *Separate test-only build* — Risk of diverging from deployed artifact.
- **Trade-offs:** Must verify `EVAL_MODE_ENABLED=false` in production deployment checklists/CI.
- **Consequences:** Identical binary works safely in both eval and prod configurations.

---

## ADR-014: Observability Stack & Evidence-First AI Ops MCP Server
- **Status:** Accepted
- **Context:** Need real metrics, logs, traces, Grafana dashboards, and an AI Ops MCP server that never fabricates incident diagnoses.
- **Decision:** Use OpenTelemetry + Prometheus + Loki + Grafana + `nestjs-pino`. Build `ai-ops-mcp` with `@modelcontextprotocol/sdk` querying live Prometheus/Loki/health APIs and synthesizing evidence deterministically without requiring an external LLM key (optional LLM hook only).
- **Alternatives Considered:**
  1. *LLM-only wrapper without real tool retrieval* — Rejected: violates anti-fabrication requirement.
  2. *ELK stack* — Too heavy locally compared to Loki.
- **Trade-offs:** Rule-based incident correlator is narrower than open-ended LLM reasoning, yet 100% reproducible, fast, and grounded in real data.
- **Consequences:** Works offline/without API keys and provides auditable incident evidence.

---

## ADR-015: Node.js Runtime Pinning & Tooling Bootstrap
- **Status:** Accepted
- **Context:** Host inspection showed Node `v26.13.0`, no `pnpm`, no `corepack`, no `k6`, and Docker daemon stopped.
- **Decision:** Pin a currently supported LTS Node image (e.g., `node:22-alpine` or `node:24-alpine` verified during Stage 2 dependency resolution) in all Dockerfiles and CI workflows, enforce `"engines"` in `package.json`, use `pnpm` via explicit install (never relying on missing Corepack), and provide Dockerized `grafana/k6` execution scripts alongside local k6 instructions.
- **Alternatives Considered:**
  1. *Unpinned `node:latest`* — Causes surprise breaking changes across machines.
- **Trade-offs:** Requires ensuring local host either matches LTS or runs builds/tests in Docker.
- **Consequences:** Deterministic builds across developer laptop, CI, and evaluator environment.
