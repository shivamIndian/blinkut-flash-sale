# Blinkut Flash Sale — Technical Walkthrough Guide (Q1–Q10)

Concise engineering answers grounded directly in this repository's implementation and measured results.

---

### 1. What is the inventory consistency model?
- **Strong consistency (linearizable per `(store_id, product_id)`)** inside `inventory_db` (PostgreSQL). Every stock and reservation mutation commits inside a single ACID transaction with `CHECK` constraints (`available_qty >= 0`, `available_qty + reserved_qty + confirmed_qty = total_qty`).
- **Eventual consistency** for `catalog_db` and Redis caches (updated asynchronously via `inventory.events` with monotonic `aggregate_version` guards). Typical staleness is sub-second under normal lag, bounded by Redis TTL (`30s ± 5s`) if an invalidation is missed.
- **At-least-once delivery with idempotent processing** across Redpanda, webhooks, and client retries (never falsely claiming network-level exactly-once).

### 2. How is zero overselling guaranteed?
Through **database-enforced invariants — never Redis locks alone and never read-then-write**:
1. Single atomic conditional SQL update:
   `UPDATE inventory_items SET available_qty = available_qty - $1, reserved_qty = reserved_qty + $1, version = version + 1 WHERE store_id = $2 AND product_id = $3 AND available_qty >= $1 RETURNING ...`
2. PostgreSQL `CHECK` constraints prevent negative quantities and enforce `available_qty + reserved_qty + confirmed_qty = total_qty`.
3. Single-transition reservation state machine (`WHERE status = 'ACTIVE'`).
4. Verified live on PostgreSQL 18.3: **100 vs 10**, **1,000 vs 100**, and **400 vs 100 HTTP load** all produced **`oversell_count = 0`**.

### 3. What was the hardest race condition?
**Confirming a reservation at the exact instant TTL expiration fires** — especially when a delayed `payment.succeeded` webhook arrives simultaneously with the scheduled expiry sweeper.
- **Fix:** Both `confirmReservation()` and `expireBatch()` acquire a row-level `FOR UPDATE` lock on the **`reservations` row FIRST** (and `expireBatch` uses `FOR UPDATE SKIP LOCKED` sorted deterministically by `(store_id, product_id)` to avoid cross-row deadlocks).
- If `confirmReservation()` observes `expires_at <= now()`, it **returns** (instead of throwing!) after transitioning `ACTIVE → EXPIRED` and restoring stock so the lazy expiry commits cleanly.
- If expiry wins, Checkout Saga receives `409 RESERVATION_EXPIRED` and triggers safe **`COMPENSATING_REFUND → REFUNDED`** instead of overselling.

### 4. Why was this broker selected?
**Redpanda** (Kafka-API-compatible):
- Strict per-key partition ordering (`{store_id}:{product_id}` for inventory/catalog; `{order_id}` for orders/payments).
- Durable replayable commit log for CQRS catalog rebuilds and DLQ triage.
- Native Prometheus `/public_metrics` endpoint and single C++ binary footprint (far lighter than ZooKeeper/KRaft JVM Kafka in Docker Compose).
- Drop-in compatibility with KafkaJS / managed Apache Kafka / MSK via `KAFKA_BROKERS` env var.

### 5. What happens if the broker is unavailable?
- **No data is lost and no dual writes happen:** business transactions commit their state **and** `outbox_events` row atomically inside PostgreSQL.
- `OutboxPublisherWorker` retries with exponential backoff (capped at `30s`) while preserving strict head-of-line per-aggregate ordering (`pg_try_advisory_xact_lock`).
- `MessagingRuntime` connects lazily and retries in the background without crashing HTTP servers.
- **Catalog keeps returning `200 OK`** from Redis / `catalog_db` with honest `read_model_stale_ms`.
- Once Redpanda recovers, the outbox drains in exact `aggregate_version` order and consumers deduplicate via `processed_events`.

### 6. What happens when payment succeeds after reservation expiration?
The system **never fulfills an order without valid confirmed inventory**:
1. `inventory-service` rejects `confirm` with `409 RESERVATION_EXPIRED`.
2. `checkout-service` transitions the order to `COMPENSATING_REFUND`, emits `order.compensation_started`, and calls `payment-service` `POST /internal/payments/:id/refund` with idempotency key `refund-{orderId}-REFUND`.
3. `payment-service` transitions `SUCCEEDED → REFUNDED` (inserting into `payment_refunds` with `UNIQUE(payment_id, compensation_type)`) and emits `payment.refunded`.
4. `checkout-service` marks the order **`REFUNDED`** and emits `order.refunded` to notify the customer.

### 7. Why does the catalog remain available during inventory failure?
**Strict architectural and data isolation:**
- `catalog-service` owns `catalog_db` and has **zero HTTP client, shared semaphore, or DB connection** to `inventory-service` or `inventory_db`.
- `GET /api/stores/:storeId/products` reads solely from Redis cache-aside (with singleflight stampede protection) and falls back transparently to `catalog_db` if Redis fails.
- Verified in `services/api-gateway/test/traffic-control.test.ts` (Catalog returns `200 OK` while Inventory is slow/down and while Redis is down).

### 8. What breaks first at 10× traffic?
1. **Single hot-row lock contention in `inventory_db`** on the top 1–2 viral SKUs (all `UPDATE inventory_items ... WHERE store_id = $2 AND product_id = $3` serialize on one PostgreSQL row lock).
2. **PostgreSQL connection pool saturation** if admission control caps (`ADMISSION_MAX_INFLIGHT`) are tuned too high or PgBouncer is absent.
3. **Single-node Redpanda / Redis** memory, network I/O, or single-replica polling lag on `outbox_events`.
4. **API Gateway CPU/event-loop pressure** for JWT HMAC verification + upstream proxying under bursts.

### 9. How does the system recover from consumer failure?
- Consumers run with `autoCommit: false`.
- The Inbox row (`processed_events(event_id PRIMARY KEY)`) and state mutation commit inside **one PostgreSQL transaction**, **before** Kafka offset commit.
- Proven via real OS `SIGKILL` chaos test (`scripts/chaos-test.mjs`): killing a consumer mid-tx rolls back both Inbox and notification rows; restarted consumer re-processes cleanly once.
- Poison-pill or `SequenceGapError` failures retry `3×` with exponential backoff before routing to `<topic>.dlq` so partitions never permanently stall.

### 10. How would the architecture evolve for 500 dark stores and significantly higher traffic?
- **Shard / partition hot SKUs:** Partition `inventory_db` by `store_id` (Citus or dedicated regional shards) so 500 dark stores never contend on one DB node; for a single viral SKU, split stock across sub-buckets (e.g., 16–32 virtual inventory buckets per SKU) with automatic rebalancing.
- **Database tier:** Dedicated RDS/Cloud SQL instances per service + PgBouncer transaction pooling + read replicas for analytics/reconciliation.
- **Event backbone:** Multi-broker Redpanda/Kafka cluster (`replicationFactor: 3`, `min.insync.replicas: 2`, higher partition count e.g., `64`), plus CDC (Debezium) if outbox polling latency becomes a bottleneck.
- **Edge & compute:** Horizontally autoscale stateless `api-gateway` and `catalog-service` behind CDN/edge caching for read traffic; enforce regional Redis Cluster for rate limiting, admission control, and waiting rooms.
- **Observability:** Distributed Tempo/Jaeger trace backend, Thanos/Mimir long-term Prometheus storage, and SLO burn-rate alerts feeding the AI Ops MCP copilot.
