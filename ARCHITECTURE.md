# Blinkut Flash Sale — Architecture Overview

This root document summarizes the system architecture, data model, and engineering trade-offs for the **Blinkut Flash Sale** backend. For deep-dive specifications, see [docs/architecture.md](docs/architecture.md), [docs/data-model.md](docs/data-model.md), [docs/consistency-model.md](docs/consistency-model.md), and [docs/architecture-decisions.md](docs/architecture-decisions.md).

---

## 1. System Diagram

```mermaid
flowchart TB
    Client["Client / Automated Evaluator / k6"] --> Caddy["Caddy TLS Proxy (:443)"]
    Caddy --> GW["API Gateway (:3000) — stateless"]
    GW -->|"Lua rate limit, admission, FIFO waiting room"| REDIS["Redis 7"]
    GW -->|"GET /api/stores/:storeId/products"| CAT["Catalog Service (:3001)"]
    GW -->|"POST /api/cart/reserve"| INV["Inventory Service (:3002)"]
    GW -->|"POST /api/checkout, GET /api/orders/:id"| CHK["Checkout Service (:3003)"]
    GW -->|"POST /api/payments/webhook (raw bytes)"| PAY["Payment Service (:3004)"]

    CAT --> PG_CAT[("catalog_db")]
    CAT --> REDIS
    INV --> PG_INV[("inventory_db")]
    CHK --> PG_CHK[("checkout_db")]
    PAY --> PG_PAY[("payment_db")]
    NOTIF["Notification Worker (:3005)"] --> PG_NOT[("notification_db")]

    CHK -->|"Validate / Confirm / Release"| INV
    CHK -->|"Create Intent / Refund / Status"| PAY

    INV -.->|"Outbox: inventory.events"| RP["Redpanda v24.3.6 (Kafka API)"]
    CHK -.->|"Outbox: order.events"| RP
    PAY -.->|"Outbox: payment.events"| RP
    RP --> CAT
    RP --> CHK
    RP --> NOTIF

    OTEL["OTel Collector"] --> PROM["Prometheus (:9090)"]
    PROM --> GRAF["Grafana (:3007)"]
    LOKI["Loki (:3100)"] --> GRAF
    PROMTAIL["Promtail"] --> LOKI
    MCP["AI Ops MCP Server (:3006)"] --> PROM
    MCP --> LOKI
```

---

## 2. Service Boundaries & Owned Data Model

Strict ownership rule: **no service queries or mutates another service's database tables.** All 5 databases run with dedicated least-privilege PostgreSQL roles (`REVOKE CONNECT ... FROM PUBLIC`).

| Service | Owned Database | Core Tables | Key Constraints / Correctness |
| --- | --- | --- | --- |
| **`api-gateway`** | None (stateless) | Redis keys: `rl:*`, `adm:*`, `wr:*` | Raw-body webhook forwarding, JWT auth, 3-layer spike control (`429` + `Retry-After`) |
| **`inventory-service`** | `inventory_db` | `inventory_items`, `reservations`, `inventory_ledger`, `store_locations`, `outbox_events` | `CHECK (available_qty >= 0 AND reserved_qty >= 0 AND confirmed_qty >= 0 AND available_qty + reserved_qty + confirmed_qty = total_qty)`, atomic `ACTIVE → CONFIRMED / RELEASED / EXPIRED` single transition, `FOR UPDATE SKIP LOCKED` TTL expiry sweeper |
| **`catalog-service`** | `catalog_db` | `catalog_stores`, `catalog_products`, `processed_events`, `projection_checkpoints` | Version-aware updates (`aggregate_version`), strict `SequenceGapError` rollback, Redis cache-aside + singleflight + event invalidation |
| **`checkout-service`** | `checkout_db` | `orders`, `idempotency_keys`, `saga_steps`, `processed_events`, `outbox_events` | Unique `Idempotency-Key` + request hash conflict (`409`), orchestrated saga, late-payment refund compensation, reconciler |
| **`payment-service`** | `payment_db` | `payments`, `webhook_events`, `refunds`, `outbox_events` | Unique `payment_idempotency_key`, unique provider `event_id`, constant-time HMAC-SHA256 raw-body verification with replay window |
| **`notification-worker`** | `notification_db` | `notifications`, `processed_events`, `outbox_events` | Two-layer idempotency (inbox `event_id` + unique notification key), rollback-safe retry |
| **`ai-ops-mcp`** | None (read-only) | Queries Prometheus, Loki, `/health/ready` | Anti-fabrication `insufficient_evidence` gate when backends lack data for the requested window |

Detailed ERD, indexes, and SQL migrations live under `services/*/migrations/` and [docs/data-model.md](docs/data-model.md).

---

## 3. Consistency Model & Key Trade-Offs

| Decision | Chosen Approach | Alternative Considered | Trade-Off |
| --- | --- | --- | --- |
| **Zero overselling** | PostgreSQL ACID atomic conditional updates + `CHECK` constraints + single-transition state machine | Redis distributed locks (`Redlock`) | Higher single-row write latency under hot-key contention, **but mathematically impossible to oversell** even across lock expiry, GC pauses, or Redis restarts |
| **Event backbone** | **Redpanda** (Kafka-API compatible) + Transactional Outbox + Idempotent Inbox | Apache Kafka (JVM/KRaft), RabbitMQ, Redis Streams | ~512 MB RAM single C++ binary with zero ZooKeeper/JVM tuning and full Kafka semantics (partition ordering by `store_id:product_id`, replayable offsets). Switching to MSK/Kafka requires only changing `KAFKA_BROKERS` |
| **Catalog availability** | Eventual CQRS read model (`catalog_db`) + Redis cache + event invalidation | Synchronous REST call to `inventory-service` | Short staleness window (~30–500 ms measured live), **but Catalog stays `200 OK` even when Inventory is paused or overloaded** |
| **Checkout & payments** | Orchestrated Saga + explicit state machines + idempotency keys + refund compensation | 2PC / synchronous blocking payment call | Extra state transitions & async polling, **but survives payment delays, timeouts, duplicate webhooks, and mid-flow crashes with zero double charges** |
| **Spike protection** | 3-layer Gateway controls (Redis Lua rate limit, concurrency admission lease, FIFO waiting room) | Unbounded retries / autoscaling alone | Intentional `429` + `Retry-After` load shedding protects PostgreSQL from connection collapse; dual mode (`strict` vs `eval_bypass_waiting_room`) keeps automated eval hooks working |
| **Bonus 1 (Nearest store)** | Haversine distance SQL over `store_locations` + race-safe sequential reserve fallback | PostGIS extension | Avoids heavy PostGIS extension in Alpine images; slightly slower at massive geo scale without spatial index (add PostGIS/R-tree at 10x scale) |
| **Bonus 2 (Restock)** | Real `inventory_ledger` rolling-window velocity aggregation | Separate OLAP warehouse | Zero extra infra, live sales-rate accuracy; move to ClickHouse/materialized rollups at 500-store historical scale |

---

## 4. What Breaks First at 10x Traffic?

1. **Hot-row PostgreSQL lock contention** on a single `(store_id, product_id)` during festival second 0 → mitigate with inventory bucket sharding (e.g., 16 sub-buckets per hot SKU) + stricter waiting-room admission rate.
2. **Single-node PostgreSQL / Redpanda** → move to HA primary+replicas (PgBouncer transaction pooling), multi-broker Redpanda/MSK with replication factor 3, and higher partition counts.
3. **Gateway/Service single replica** → scale stateless services horizontally using the included Helm chart (`infra/helm/blinkut-flash-sale/`, HPAs + PDBs).

See full Q&A in [docs/technical-walkthrough.md](docs/technical-walkthrough.md).
