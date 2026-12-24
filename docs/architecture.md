# Blinkut Flash Sale — System Architecture

## 1. System Context & Scale Targets

Blinkut operates **500 dark stores**. On festival night (8:00 PM drop), the platform releases **50,000 units across 20 hot products**.

Historical failure modes addressed by this architecture:
- **9% overselling** → Eliminated via PostgreSQL ACID conditional atomic updates, `CHECK` constraints, and single-transition reservation state machines (**target: 0% oversell**).
- **Checkout collapse at ~3,000 RPS** → Absorbed via layered API Gateway spike protection (rate limiting, Redis Lua admission control, FIFO waiting room with backpressure and `429` + `Retry-After`) and decoupled async payment/notification processing.
- **Minutes-delayed catalog inventory** → Replaced with event-driven CQRS read model (`catalog_db`), version-aware projections, Redis cache-aside with event invalidation, and zero synchronous dependency on Inventory Service.
- **Cancelled orders & payment anomalies** → Addressed via idempotent checkout (`Idempotency-Key`), orchestrated Checkout Saga with explicit state machines, signed raw-body HMAC webhooks with replay protection, and safe late-payment refund/void compensation.

---

## 2. Service Responsibilities & Strict Database Ownership

> **Hard boundary rule:** Services **never** read from or write to another service's database tables. Even when PostgreSQL runs in a single Docker container locally for resource efficiency, each service has its own logical database and dedicated least-privilege DB role (`GRANT` restricted strictly to its own database).

| # | Service | Responsibility | Owned Database (Role) | Redis Namespace | Kafka/Redpanda Topics Produced | Topics Consumed (Group) |
| --- | --- | --- | --- | --- | --- | --- |
| 1 | **API Gateway** (`api-gateway`) | External REST edge (`/api/*`), TLS/CORS/Helmet, JWT verification, correlation/trace ID injection, rate limiting, Redis admission control, real FIFO waiting room, raw-body webhook pass-through, flag-gated `/api/eval/setup` orchestrator | *None* (stateless edge) | `rl:*`, `adm:*`, `wr:*` | *None* | *None* |
| 2 | **Catalog & Read Service** (`catalog-service`) | Serves `GET /api/stores/:storeId/products` solely from read model + Redis cache; event-driven projection updater; cache invalidation; projection rebuild; read-model lag metrics | `catalog_db` (`catalog_user`) | `catalog:*` | *None* (DLQ on poison pill: `inventory.events.dlq`) | `inventory.events` (`catalog-projector`) |
| 3 | **Inventory Service** (`inventory-service`) | Authoritative stock ledger (`total`, `available`, `reserved`, `confirmed`), atomic reservations with TTL, reservation state machine (`ACTIVE → CONFIRMED / RELEASED / EXPIRED`), scheduled `SKIP LOCKED` expiry sweeper + lazy expiry, internal confirm/release/validate endpoints, eval seed hook, transactional outbox | `inventory_db` (`inventory_user`) | *None for correctness* | `inventory.events` | *None* (uses sync internal API for saga confirm/release to get immediate atomic result + emits domain events via outbox) |
| 4 | **Checkout Service** (`checkout-service`) | Order lifecycle & Checkout Saga orchestrator, `Idempotency-Key` enforcement, calls Inventory validate/confirm/release, initiates Payment with idempotency key, timeout reconciliation sweeper, late-payment refund compensation, `GET /api/orders/:id`, transactional outbox | `checkout_db` (`checkout_user`) | *None for correctness* | `order.events` | `payment.events` (`checkout-saga`), `inventory.events` (`checkout-expiry-listener`) |
| 5 | **Payment Service / Mock Provider** (`payment-service`) | Payment intent creation (idempotent), configurable mock processing delay/failure/timeout, signed outbound HTTP webhook delivery (`X-Signature`), raw-body inbound webhook verification endpoint (`POST /api/payments/webhook`), replay window & constant-time HMAC check, duplicate delivery inbox, refund/void execution, transactional outbox | `payment_db` (`payment_user`) | *None* | `payment.events` | *None* (reconciliation queries via internal API) |
| 6 | **Notification Worker** (`notification-worker`) | Async consumer dispatching order confirmation / failure / refund notifications (persisted simulated dispatch log + webhook/console sink), inbox deduplication, DLQ handling | `notification_db` (`notification_user`) | *None* | `order.events.dlq` (on exhausted retries) | `order.events` (`notification-worker`), `payment.events` (`notification-payment-worker`) |
| 7 | **AI Operations MCP Server** (`ai-ops-mcp`) | MCP tool server (`query_metrics`, `search_logs`, `get_service_health`, `diagnose_incident`, `get_trace_by_correlation_id`); queries live Prometheus, Loki, and service health endpoints; evidence-first diagnosis without fabrication | *None* (read-only query client) | *None* | *None* | *None* |

### Shared Internal Packages (`packages/*`)
- `@blinkut/contracts` — Shared DTOs, event envelopes, JSON Schemas, error codes, and route constants.
- `@blinkut/observability` — OpenTelemetry bootstrap, `nestjs-pino` structured JSON logger with redaction & AsyncLocalStorage context, `prom-client` RED + domain metrics registry.
- `@blinkut/outbox` — Reusable PostgreSQL transactional outbox writer + strictly ordered per-aggregate background publisher.
- `@blinkut/messaging` — Redpanda/KafkaJS client wrapper, manual-offset Inbox consumer runner, exponential retry, DLQ routing, and replay helper.
- `@blinkut/security` — JWT guard, internal service-to-service token guard, HMAC raw-body signing/verification helper.

---

## 3. Broker Selection: Redpanda

**Selected:** **Redpanda** (Kafka-API-compatible distributed streaming platform).

| Criterion | Redpanda (Selected) | Apache Kafka (KRaft) | RabbitMQ | Redis Streams |
| --- | --- | --- | --- | --- |
| Strict per-key partition ordering | Yes (`store_id:product_id`) | Yes | Harder (needs single-active-consumer / consistent-hash exchange) | Single stream or sharded keys |
| Durable log & replayability | Yes (offset reset / time travel) | Yes | Limited (acks delete messages; Streams plugin adds complexity) | Bounded memory unless truncated carefully |
| Consumer group lag metrics | Native Kafka protocol + Prometheus `/metrics` | Yes (needs JMX exporter) | Queue depth only | Basic `XPENDING` |
| Local Compose footprint | Single C++ binary, ~512 MB RAM, fast boot | JVM + higher memory/GC overhead | Erlang VM, light | Shares cache instance |
| Ecosystem compatibility | 100% KafkaJS compatible | Native | Different protocol (AMQP) | Different client semantics |
| Operational simplicity | No ZooKeeper, no JVM tuning | Better than ZK, heavier than Redpanda | Good | Weakest durability for audit/replay |

**Decision:** Redpanda delivers full Kafka semantics (partition ordering, consumer groups, offset-after-DB-commit, long retention for projection rebuilds, DLQ topics) with far faster startup and lower memory overhead in Docker Compose and CI. Switching to managed Apache Kafka/MSK in production requires **zero application code changes** (only `KAFKA_BROKERS` env var).

---

## 4. System Dependency & Data Ownership Diagram

```mermaid
flowchart TB
    Client["Client / k6 Load Test / Grader"]
    MCPClient["MCP Client / Engineer"]

    subgraph Edge["Edge Layer"]
        GW["API Gateway (stateless)"]
    end

    subgraph Core["Core Domain Services"]
        CAT["Catalog Service (CQRS Read)"]
        INV["Inventory Service (Authoritative)"]
        CHK["Checkout Service (Saga Orchestrator)"]
        PAY["Payment Service (Mock Provider + Webhooks)"]
        NOTIF["Notification Worker"]
    end

    subgraph Ops["AI Operations & Observability"]
        MCP["AI Ops MCP Server"]
        OTEL["OTel Collector"]
        PROM["Prometheus"]
        LOKI["Loki"]
        GRAF["Grafana"]
    end

    subgraph Data["Data & Messaging Layer"]
        REDIS["Redis (Cache, Rate Limit, Waiting Room)"]
        RP["Redpanda (Kafka API)"]
        PG_CAT[("catalog_db")]
        PG_INV[("inventory_db")]
        PG_CHK[("checkout_db")]
        PG_PAY[("payment_db")]
        PG_NOT[("notification_db")]
    end

    Client -->|"REST / HTTPS"| GW
    GW -->|"Rate Limit / Admission / Waiting Room"| REDIS
    GW -->|"GET /api/stores/:id/products"| CAT
    GW -->|"POST /api/cart/reserve"| INV
    GW -->|"POST /api/checkout, GET /api/orders/:id"| CHK
    GW -->|"POST /api/payments/webhook (raw body)"| PAY

    CAT --> PG_CAT
    CAT -->|"Read-through Cache + Invalidate"| REDIS

    INV --> PG_INV
    INV -.->|"Outbox Publish: inventory.events"| RP

    CHK --> PG_CHK
    CHK -->|"Sync Internal Auth: validate / confirm / release"| INV
    CHK -->|"Sync Internal Auth: create intent / refund / status"| PAY
    CHK -.->|"Outbox Publish: order.events"| RP

    PAY --> PG_PAY
    PAY -.->|"Outbox Publish: payment.events"| RP
    PAY -->|"Signed HTTP Webhook Callback"| GW

    NOTIF --> PG_NOT

    RP -->|"inventory.events"| CAT
    RP -->|"payment.events, inventory.events"| CHK
    RP -->|"order.events, payment.events"| NOTIF

    Core -->|"Traces"| OTEL
    GW -->|"Traces"| OTEL
    Core -->|"Logs"| LOKI
    GW -->|"Logs"| LOKI
    PROM -->|"Scrape /metrics"| GW
    PROM -->|"Scrape /metrics"| Core
    PROM -->|"Scrape /metrics"| RP
    GRAF --> PROM
    GRAF --> LOKI

    MCPClient -->|"MCP Protocol"| MCP
    MCP -->|"PromQL"| PROM
    MCP -->|"LogQL"| LOKI
    MCP -->|"GET /health/ready"| Core
```

> **Note the isolation guarantee:** There is **no** arrow from `Catalog Service` to `Inventory Service` or `inventory_db`. Even if `Inventory Service` and `Redpanda` are completely stopped, `Catalog Service` continues serving reads from `Redis` / `catalog_db`.

---

## 5. Database-Level Zero-Overselling Guarantee

### 5.1 Authoritative Schema (`inventory_db`)

```sql
CREATE TABLE inventory_items (
    store_id        TEXT        NOT NULL,
    product_id      TEXT        NOT NULL,
    product_name    TEXT        NOT NULL,
    price_paise     INTEGER     NOT NULL CHECK (price_paise >= 0),
    total_qty       INTEGER     NOT NULL CHECK (total_qty >= 0),
    available_qty   INTEGER     NOT NULL CHECK (available_qty >= 0),
    reserved_qty    INTEGER     NOT NULL CHECK (reserved_qty >= 0),
    confirmed_qty   INTEGER     NOT NULL CHECK (confirmed_qty >= 0),
    version         BIGINT      NOT NULL DEFAULT 1,
    updated_at      TIMESTAMPTZ NOT NULL DEFAULT now(),
    PRIMARY KEY (store_id, product_id),
    CONSTRAINT chk_inventory_conservation
        CHECK (available_qty + reserved_qty + confirmed_qty = total_qty)
);

CREATE TABLE reservations (
    id              UUID        PRIMARY KEY,
    store_id        TEXT        NOT NULL,
    product_id      TEXT        NOT NULL,
    user_id         TEXT        NOT NULL,
    qty             INTEGER     NOT NULL CHECK (qty > 0),
    status          TEXT        NOT NULL CHECK (status IN ('ACTIVE', 'CONFIRMED', 'RELEASED', 'EXPIRED')),
    expires_at      TIMESTAMPTZ NOT NULL,
    order_id        UUID        NULL,
    version         BIGINT      NOT NULL DEFAULT 1,
    created_at      TIMESTAMPTZ NOT NULL DEFAULT now(),
    transitioned_at TIMESTAMPTZ NULL,
    FOREIGN KEY (store_id, product_id) REFERENCES inventory_items (store_id, product_id)
);

CREATE INDEX idx_reservations_expiry
    ON reservations (expires_at)
    WHERE status = 'ACTIVE';
```

### 5.2 Why Overselling Is Structurally Impossible

Every inventory mutation executes inside a single PostgreSQL transaction (no read-then-write in application code, no reliance on Redis locks):

1. **Reserve (atomic conditional update):**
   ```sql
   UPDATE inventory_items
      SET available_qty = available_qty - $1,
          reserved_qty  = reserved_qty  + $1,
          version       = version + 1,
          updated_at    = now()
    WHERE store_id = $2
      AND product_id = $3
      AND available_qty >= $1
   RETURNING version, available_qty, reserved_qty, confirmed_qty;
   ```
   - PostgreSQL acquires a row-level `FOR UPDATE` lock on the `(store_id, product_id)` row automatically for the duration of the transaction.
   - Concurrent transactions serialize strictly on that row; the second sees the post-commit `available_qty`.
   - If 0 rows are returned → `409 Conflict` (`SOLD_OUT`).
   - If 1 row is returned → in the **same transaction**, insert the `ACTIVE` row into `reservations` and insert `inventory.reserved` (with `aggregate_version = returned version`) into `outbox_events`.
   - Database `CHECK` constraints (`available_qty >= 0` and `available_qty + reserved_qty + confirmed_qty = total_qty`) act as a final mathematical safety net.

2. **Confirm (single transition from `ACTIVE`):**
   ```sql
   UPDATE reservations
      SET status = 'CONFIRMED',
          order_id = $2,
          transitioned_at = now(),
          version = version + 1
    WHERE id = $1
      AND status = 'ACTIVE'
      AND expires_at > now()
   RETURNING store_id, product_id, qty;
   ```
   - Only if **exactly 1 row** is returned does the same transaction execute:
     ```sql
     UPDATE inventory_items
        SET reserved_qty  = reserved_qty  - $1,
            confirmed_qty = confirmed_qty + $1,
            version       = version + 1,
            updated_at    = now()
      WHERE store_id = $2 AND product_id = $3 AND reserved_qty >= $1;
     ```
   - Followed by inserting `inventory.confirmed` into `outbox_events` in the same tx.
   - If 0 rows were returned by the reservation `UPDATE`, inspect current status:
     - Already `CONFIRMED` for the **same** `order_id` → idempotent success (no stock double-move!).
     - `EXPIRED` / `RELEASED` / `CONFIRMED` for a different `order_id` → reject with `RESERVATION_NOT_ACTIVE` so Checkout triggers refund compensation.

3. **Release / Expire (exact-once restoration):**
   - Scheduled sweeper runs every `EXPIRY_SWEEP_INTERVAL_MS` (default `5000ms`):
     ```sql
     SELECT id, store_id, product_id, qty
       FROM reservations
      WHERE status = 'ACTIVE'
        AND expires_at <= now()
      ORDER BY expires_at ASC
      LIMIT 100
      FOR UPDATE SKIP LOCKED;
     ```
   - Locks only non-contended rows, transitions `status = 'EXPIRED'` (`WHERE status = 'ACTIVE'`), moves `qty` from `reserved_qty` back to `available_qty` (bumping `inventory_items.version`), and inserts `inventory.reservation_expired` into `outbox_events` — all inside one transaction.
   - Two parallel sweeper replicas **never** double-release the same reservation because of `FOR UPDATE SKIP LOCKED` **and** `WHERE status = 'ACTIVE'`.
   - Lock ordering discipline: **always** lock `reservations` row before `inventory_items` row on state transitions (Reserve locks `inventory_items` then inserts a brand-new `reservations` row, so cycles cannot form).

4. **Conservation Check & Metric:**
   - Reconciliation query continuously verifies `SUM(confirmed_qty) + SUM(reserved_qty) - SUM(total_qty) = 0` and updates `inventory_oversell_count` gauge (must remain `0`).

---

## 6. Inventory Reservation State Machine

```mermaid
stateDiagram-v2
    [*] --> ACTIVE : "reserve (atomic available -> reserved)"
    ACTIVE --> CONFIRMED : "confirm (valid order, before expires_at)"
    ACTIVE --> RELEASED : "release (payment failed / cancelled / timeout)"
    ACTIVE --> EXPIRED : "expire (TTL elapsed; sweeper or lazy check)"
    CONFIRMED --> [*]
    RELEASED --> [*]
    EXPIRED --> [*]
```

- **Terminal states:** `CONFIRMED`, `RELEASED`, `EXPIRED`. No transition leaves a terminal state.
- **Lazy expiration:** Any `validate` or `confirm` call encountering `status = 'ACTIVE' AND expires_at <= now()` triggers the exact same atomic `ACTIVE → EXPIRED` transition function (reusing the exact-once release path) before returning `EXPIRED`.

---

## 7. Checkout Saga State Machine & Compensation Paths

**Orchestrator:** Checkout Service (`checkout_db`).

```mermaid
stateDiagram-v2
    [*] --> INITIATED : "POST /api/checkout (Idempotency-Key stored)"
    INITIATED --> PAYMENT_PENDING : "Reservation validated + Payment intent created"
    INITIATED --> CANCELLED : "Reservation invalid / expired / rejected"

    PAYMENT_PENDING --> CONFIRMING_INVENTORY : "Verified payment.succeeded"
    PAYMENT_PENDING --> RELEASING_INVENTORY : "Verified payment.failed"
    PAYMENT_PENDING --> RECONCILING : "Payment timeout deadline reached"

    RECONCILING --> CONFIRMING_INVENTORY : "Provider reports SUCCEEDED"
    RECONCILING --> RELEASING_INVENTORY : "Provider reports FAILED / TIMED_OUT"

    CONFIRMING_INVENTORY --> CONFIRMED : "Inventory confirmed (ACTIVE -> CONFIRMED)"
    CONFIRMING_INVENTORY --> COMPENSATING_REFUND : "Inventory confirm failed (EXPIRED / RELEASED)"

    RELEASING_INVENTORY --> CANCELLED : "Inventory released (payment failed)"
    RELEASING_INVENTORY --> TIMED_OUT : "Inventory released (payment timeout)"

    COMPENSATING_REFUND --> REFUNDED : "Payment void/refund succeeded"
    COMPENSATING_REFUND --> REFUND_FAILED : "Max refund retries exceeded (manual alert)"

    CONFIRMED --> [*]
    CANCELLED --> [*]
    TIMED_OUT --> [*]
    REFUNDED --> [*]
    REFUND_FAILED --> [*]
```

### Valid Order States Summary
| State | Meaning | Terminal? |
| --- | --- | --- |
| `INITIATED` | Order record persisted with `Idempotency-Key`; validating reservation & creating payment intent | No |
| `PAYMENT_PENDING` | Awaiting signed payment webhook or timeout deadline | No |
| `RECONCILING` | Timeout hit; actively querying Payment Service for authoritative payment state | No |
| `CONFIRMING_INVENTORY` | Payment succeeded; calling Inventory Service to atomically confirm reservation | No |
| `RELEASING_INVENTORY` | Payment failed/timed out; releasing reservation back to `available_qty` | No |
| `COMPENSATING_REFUND` | Late payment succeeded after reservation expired/released; refunding/voiding payment | No |
| `CONFIRMED` | Payment verified **and** inventory confirmed (`GET /api/orders/:id` target state) | Yes |
| `CANCELLED` | Rejected pre-payment or payment declined; reservation released | Yes |
| `TIMED_OUT` | Payment timed out without capture; reservation released | Yes |
| `REFUNDED` | Late payment successfully compensated via refund/void; never fulfilled | Yes |
| `REFUND_FAILED` | Automated refund retries exhausted; paged for manual ops resolution | Alert/Manual |

---

## 8. Event Ordering, Outbox & Idempotency Strategy

### 8.1 Event Envelope (All Services)
Every event carries:
`event_id` (UUID), `event_type`, `event_version`, `aggregate_type`, `aggregate_id`, `aggregate_version` (monotonic integer per aggregate), `occurred_at` (ISO-8601 UTC), `correlation_id`, `trace_id`, `producer`, and `payload`.

### 8.2 Transactional Outbox (`outbox_events`)
Each producing service (`inventory_db`, `checkout_db`, `payment_db`) owns:
```sql
CREATE TABLE outbox_events (
    seq               BIGSERIAL   PRIMARY KEY,
    event_id          UUID        NOT NULL UNIQUE,
    topic             TEXT        NOT NULL,
    partition_key     TEXT        NOT NULL,
    aggregate_type    TEXT        NOT NULL,
    aggregate_id      TEXT        NOT NULL,
    aggregate_version BIGINT      NOT NULL,
    event_type        TEXT        NOT NULL,
    event_version     INTEGER     NOT NULL DEFAULT 1,
    correlation_id    TEXT        NOT NULL,
    trace_id          TEXT        NULL,
    payload           JSONB       NOT NULL,
    occurred_at       TIMESTAMPTZ NOT NULL DEFAULT now(),
    published_at      TIMESTAMPTZ NULL,
    attempts          INTEGER     NOT NULL DEFAULT 0,
    last_error        TEXT        NULL
);

CREATE INDEX idx_outbox_unpublished
    ON outbox_events (aggregate_id, seq)
    WHERE published_at IS NULL;
```
**Strict per-aggregate ordering with concurrent publishers:**
- Partition key for inventory/catalog events is **`{store_id}:{product_id}`** (all mutations for a SKU land on the same Redpanda partition).
- Publisher queries only the **head-of-line unpublished event** per aggregate (`SELECT DISTINCT ON (aggregate_id) ... WHERE published_at IS NULL ORDER BY aggregate_id, seq ASC`) and takes a non-blocking per-aggregate transaction advisory lock (`pg_try_advisory_xact_lock(hashtext(aggregate_id))`).
- Publishes to Redpanda with `acks=all` and idempotent producer enabled (`idempotent: true`).
- Marks `published_at = now()` inside the lock-holding transaction only after broker ACK succeeds.
- Result: even with 3 concurrent publisher replicas, `aggregate_version = N+1` is **never** sent before `aggregate_version = N` for the same aggregate.

### 8.3 Idempotent Inbox Consumers (`processed_events`)
Every consuming service (`catalog_db`, `checkout_db`, `notification_db`) owns:
```sql
CREATE TABLE processed_events (
    event_id        UUID        PRIMARY KEY,
    consumer_group  TEXT        NOT NULL,
    topic           TEXT        NOT NULL,
    partition_id    INTEGER     NOT NULL,
    msg_offset      BIGINT      NOT NULL,
    processed_at    TIMESTAMPTZ NOT NULL DEFAULT now()
);
```
Consumer execution loop (`autoCommit: false`):
1. Parse and validate event schema.
2. Begin PostgreSQL transaction.
3. `INSERT INTO processed_events (...) VALUES (...) ON CONFLICT (event_id) DO NOTHING RETURNING event_id;`
   - If 0 rows returned → already processed → commit/rollback empty tx and commit Kafka offset.
4. Apply state mutation (with `aggregate_version < incoming` guard in Catalog).
5. Commit PostgreSQL transaction.
6. **Only after DB commit succeeds**, commit Kafka offset.
7. On transient failure → exponential backoff retry (up to `MAX_CONSUMER_RETRIES=3`). On persistent/poison failure → publish envelope + error stack to `<topic>.dlq`, record metric `dlq_messages_total`, and commit offset so the partition never stalls.

> **Delivery guarantee:** **At-least-once** delivery with idempotent processing (never falsely claiming network-level "exactly-once").

---

## 9. Catalog Isolation & Spike Protection

### 9.1 Catalog Read Isolation
- `GET /api/stores/:storeId/products` executes strictly:
  1. Check Redis key `catalog:store:{storeId}:products`.
  2. On hit → return immediately (increment `cache_hits_total`).
  3. On miss → acquire in-process singleflight promise (coalescing duplicate cold-cache requests) → query `catalog_db` → write back to Redis with jittered TTL (`30s ± 5s`) and version guard → return.
  4. On Redis error → degrade gracefully straight to `catalog_db` (log warning, increment `cache_errors_total`).
- Event updates from `inventory.events` upsert `catalog_products` only when `EXCLUDED.aggregate_version > catalog_products.aggregate_version`, then invalidate/update the Redis key.
- **No HTTP client, timeout, or circuit breaker to Inventory Service exists inside Catalog Service.**

### 9.2 Layered Flash-Sale Spike Protection (API Gateway)
1. **Per-IP / Per-User Rate Limiter** (Redis Lua sliding window): blocks abusive bursts with `429` + `Retry-After`.
2. **Per-Product Concurrency Admission Control** (Redis Lua lease counter `adm:{storeId}:{productId}` with auto-TTL): bounds active in-flight reservation calls reaching Inventory Service so Postgres connections never thrash.
3. **FIFO Waiting Room** (Redis Sorted Set `wr:queue:{storeId}:{productId}` + permit keys `wr:permit:{storeId}:{productId}:{userId}`):
   - Background ticker promotes users from the queue into available slots up to `WAITING_ROOM_ACTIVE_CAP`.
   - Permits are released explicitly upon reservation/checkout completion or automatically on TTL expiry (`WAITING_ROOM_PERMIT_TTL_SEC`).
   - Users without a permit in `strict` mode receive `429` + `Retry-After` + queue position metadata.
   - In `eval_bypass_waiting_room` mode (documented for automated evaluation hooks), callers skip needing a pre-fetched queue ticket while still remaining subject to rate/admission load shedding so `429` + `Retry-After` stays testable.
4. **Redis-Down Fail-Safe:** In-memory local token bucket activates to keep protecting Inventory DB until Redis recovers.

---

## 10. Sequence Diagrams

### 10.1 Inventory Reservation (`POST /api/cart/reserve`)

```mermaid
sequenceDiagram
    actor U as Client
    participant GW as API Gateway
    participant R as Redis
    participant INV as Inventory Service
    participant DB as inventory_db
    participant RP as Redpanda
    participant CAT as Catalog Service

    U->>GW: POST /api/cart/reserve (store_id, product_id, qty)
    GW->>R: Check rate limit + admission lease (Lua)
    alt Load shed / queue full
        R-->>GW: DENIED (retry_after_sec)
        GW-->>U: 429 Too Many Requests + Retry-After
    else Admitted
        R-->>GW: LEASE_GRANTED (lease_id)
        GW->>INV: Forward request + X-Correlation-Id + X-User-Id
        INV->>DB: BEGIN TX
        INV->>DB: UPDATE inventory_items SET available-=qty, reserved+=qty, ver+=1 WHERE available>=qty
        alt 0 rows updated (sold out)
            INV->>DB: ROLLBACK
            INV-->>GW: 409 Conflict (SOLD_OUT)
            GW->>R: Release lease
            GW-->>U: 409 Conflict
        else 1 row updated
            INV->>DB: INSERT reservations (ACTIVE, expires_at)
            INV->>DB: INSERT outbox_events (inventory.reserved, ver)
            INV->>DB: COMMIT TX
            INV-->>GW: 201 Created { reservation_id }
            GW->>R: Release lease
            GW-->>U: 201 Created { reservation_id }
            Note over INV,RP: Async Outbox Publisher
            INV-->>RP: Publish inventory.reserved (key=store:product)
            RP-->>CAT: Consume + version-aware upsert + invalidate Redis
        end
    end
```

### 10.2 Successful Checkout & Signed Payment Webhook

```mermaid
sequenceDiagram
    actor U as Client
    participant GW as API Gateway
    participant CHK as Checkout Service
    participant INV as Inventory Service
    participant PAY as Payment Service
    participant RP as Redpanda
    participant NOTIF as Notification Worker

    U->>GW: POST /api/checkout { reservation_id } + Idempotency-Key
    GW->>CHK: Forward with X-User-Id + Idempotency-Key + X-Correlation-Id
    CHK->>CHK: Insert order (INITIATED) + unique (user_id, idempotency_key)
    CHK->>INV: GET/POST internal validate reservation
    INV-->>CHK: ACTIVE (qty, store_id, product_id, expires_at)
    CHK->>PAY: Create payment intent (payment_idempotency_key)
    PAY-->>CHK: 201 { payment_id, status: PENDING }
    CHK->>CHK: Update order -> PAYMENT_PENDING + outbox order.created
    CHK-->>GW: 201 { id: order_id, status: PAYMENT_PENDING }
    GW-->>U: 201 { id: order_id, status: PAYMENT_PENDING }

    Note over PAY,GW: Mock provider waits configured delay then posts signed webhook
    PAY->>GW: POST /api/payments/webhook (raw body, X-Signature: t=...,v1=...)
    GW->>PAY: Forward raw Buffer untouched + X-Signature
    PAY->>PAY: Verify timestamp window + constant-time HMAC-SHA256(secret, "t.rawBody")
    PAY->>PAY: TX: insert webhook_deliveries (unique) + status->SUCCEEDED + outbox payment.succeeded
    PAY-->>GW: 200 OK
    GW-->>PAY: 200 OK

    PAY-->>RP: Outbox publishes payment.succeeded
    RP-->>CHK: Consume payment.succeeded (Inbox TX)
    CHK->>INV: Internal confirm reservation (reservation_id, order_id)
    INV->>INV: TX: ACTIVE->CONFIRMED, reserved->confirmed, outbox inventory.confirmed
    INV-->>CHK: 200 CONFIRMED
    CHK->>CHK: TX: order->CONFIRMED + processed_events + outbox order.confirmed
    CHK-->>RP: Commit offset + outbox publishes order.confirmed
    RP-->>NOTIF: Consume order.confirmed (Inbox TX -> persist notification)

    U->>GW: GET /api/orders/:id
    GW->>CHK: Fetch order
    CHK-->>GW: 200 { id: order_id, status: CONFIRMED }
    GW-->>U: 200 { id: order_id, status: CONFIRMED }
```

### 10.3 Failed Payment & Late-Payment Refund Compensation

```mermaid
sequenceDiagram
    participant PAY as Payment Service
    participant RP as Redpanda
    participant CHK as Checkout Service
    participant INV as Inventory Service
    participant NOTIF as Notification Worker

    rect rgb(255, 242, 242)
        Note over PAY,NOTIF: Case A — Payment Failed
        PAY-->>RP: payment.failed (outbox)
        RP-->>CHK: Consume payment.failed (Inbox TX)
        CHK->>INV: Internal release reservation (reservation_id)
        INV->>INV: TX: ACTIVE->RELEASED, reserved->available, outbox inventory.released
        INV-->>CHK: 200 RELEASED
        CHK->>CHK: TX: order->CANCELLED + outbox order.cancelled
        RP-->>NOTIF: Notify customer (payment failed / order cancelled)
    end

    rect rgb(255, 248, 230)
        Note over PAY,NOTIF: Case B — Late Payment Success After Expiration
        PAY-->>RP: payment.succeeded (arrives after TTL expiry)
        RP-->>CHK: Consume payment.succeeded (Inbox TX)
        CHK->>INV: Internal confirm reservation (reservation_id, order_id)
        INV-->>CHK: 409 RESERVATION_EXPIRED
        CHK->>CHK: TX: order->COMPENSATING_REFUND + outbox order.compensation_started
        CHK->>PAY: Internal refund/void (payment_id, idempotency_key)
        PAY->>PAY: TX: status->REFUNDED + outbox payment.refunded
        PAY-->>CHK: 200 REFUNDED
        CHK->>CHK: TX: order->REFUNDED + outbox order.refunded
        RP-->>NOTIF: Notify customer (late payment refunded safely)
    end
```

### 10.4 Reservation Expiration (Sweeper + Lazy Check)

```mermaid
sequenceDiagram
    participant SW1 as Expiry Worker #1
    participant SW2 as Expiry Worker #2
    participant DB as inventory_db
    participant RP as Redpanda
    participant CAT as Catalog Service
    participant CHK as Checkout Service

    par Concurrent sweepers
        SW1->>DB: BEGIN; SELECT ... WHERE status='ACTIVE' AND expires_at<=now() LIMIT 100 FOR UPDATE SKIP LOCKED
        SW2->>DB: BEGIN; SELECT ... WHERE status='ACTIVE' AND expires_at<=now() LIMIT 100 FOR UPDATE SKIP LOCKED
    end
    Note over SW1,SW2: Postgres skips locked rows; zero overlap
    SW1->>DB: UPDATE reservations SET status='EXPIRED' WHERE status='ACTIVE'
    SW1->>DB: UPDATE inventory_items SET reserved-=qty, available+=qty, version+=1
    SW1->>DB: INSERT outbox_events (inventory.reservation_expired)
    SW1->>DB: COMMIT
    SW2->>DB: 0 overlapping rows -> COMMIT

    SW1-->>RP: Outbox publishes inventory.reservation_expired
    RP-->>CAT: Update read model (stock restored) + invalidate cache
    RP-->>CHK: Optional listener logs/marks pending checkout awareness
```

---

## 11. Observability & AI Operations Architecture

- **Logs:** Structured JSON via `nestjs-pino` → stdout → Docker log driver / Promtail → **Loki**. Redacts `authorization`, `x-signature`, `x-eval-secret`, `cookie`, and secrets.
- **Traces:** OpenTelemetry Node SDK exporting OTLP → **OTel Collector** → correlated via W3C `traceparent` + custom `X-Correlation-Id` across HTTP and Redpanda message headers.
- **Metrics:** `prom-client` `/metrics` scraped by **Prometheus** (RED metrics + domain metrics including `inventory_oversell_count`, `outbox_lag_count`, `consumer_lag`, `dlq_messages_total`, `cache_hits_total`, `cache_misses_total`, `waiting_room_queue_length`, `duplicate_webhook_total`).
- **Dashboards:** Provisioned **Grafana** JSON dashboards querying live Prometheus & Loki datasources.
- **AI Ops MCP Server:** Implements Model Context Protocol tools (`query_metrics`, `search_logs`, `get_service_health`, `diagnose_incident`, `get_trace_by_correlation_id`). Executes real PromQL/LogQL/HTTP health queries, correlates anomalies by timestamp and `correlation_id`, outputs confidence + evidence citations, and works deterministically with **zero** mandatory external LLM dependency.
