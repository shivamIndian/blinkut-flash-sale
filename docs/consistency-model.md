# Blinkut Flash Sale — Consistency Model

## 1. Summary Matrix

| Domain | Consistency Level | Authoritative Store | Cross-Service Propagation | Expected Staleness | Failure Behavior (Broker/Redis Down) |
| --- | --- | --- | --- | --- | --- |
| **Inventory stock** (`total`, `available`, `reserved`, `confirmed`) | **Strong (Linearizable per `(store_id, product_id)`)** | `inventory_db` (PostgreSQL) | Transactional outbox → `inventory.events` | 0 ms inside Inventory Service | Writes remain 100% consistent in Postgres; events accumulate safely in `outbox_events` |
| **Reservations** (`ACTIVE → CONFIRMED \| RELEASED \| EXPIRED`) | **Strong (Single-transition ACID state machine)** | `inventory_db` | Sync internal API for Saga + outbox events | 0 ms inside Inventory Service | Lazy expiry enforces TTL even if sweeper or broker lags |
| **Checkout & Orders** | **Strong local creation + Eventual saga confirmation** | `checkout_db` (PostgreSQL) | Sync Inventory/Payment calls + outbox → `order.events` + inbox from `payment.events` | `PAYMENT_PENDING → CONFIRMED` depends on payment delay + webhook + consumer (typically <1 s) | Pending orders reconcile automatically once broker/provider recovers |
| **Payments & Webhooks** | **Strong local state + At-least-once idempotent delivery** | `payment_db` (PostgreSQL) | Signed HTTP webhook callback + outbox → `payment.events` | Configured provider delay (default ~200 ms) | Retries outbound webhook & outbox safely; duplicate deliveries return `200 OK` no-op |
| **Catalog Read Model** (`GET /api/stores/:storeId/products`) | **Eventual consistency (Monotonic version-aware)** | `catalog_db` + Redis cache | Consumes `inventory.events` with inbox + `aggregate_version` guard | **Normal:** <500 ms<br>**Redis miss/invalidation race:** up to 30 s (`TTL`)<br>**Broker down:** bounded by outage duration | Continues serving `200 OK` from Redis/`catalog_db`; never fails because Inventory is slow |
| **Waiting Room & Admission Control** | **Best-effort atomic coordination (Redis Lua)** | Redis (`rl:*`, `adm:*`, `wr:*`) | Direct edge checks | Milliseconds | Traffic shaping only; **never** trusted as sole guarantee against overselling |
| **Notifications** | **Eventual (At-least-once + idempotent inbox)** | `notification_db` | Consumes `order.events`, `payment.events` | Typically <1 s | Queued in Redpanda until worker recovers; zero impact on orders/stock |

---

## 2. Core Mathematical Invariants

For every `(store_id, product_id)` row in `inventory_db` at every committed transaction boundary:

1. **Non-negativity:**
   - `total_qty >= 0`
   - `available_qty >= 0`
   - `reserved_qty >= 0`
   - `confirmed_qty >= 0`
2. **Stock conservation:**
   - `available_qty + reserved_qty + confirmed_qty = total_qty`
3. **Zero overselling:**
   - `confirmed_qty + active_reserved_qty <= total_qty`
   - `SUM(reservations.qty WHERE status = 'ACTIVE') = inventory_items.reserved_qty`
   - `SUM(reservations.qty WHERE status = 'CONFIRMED') = inventory_items.confirmed_qty`
4. **Reservation finality:**
   - A reservation transitions out of `ACTIVE` **at most once**.
   - Terminal states (`CONFIRMED`, `RELEASED`, `EXPIRED`) are immutable.
5. **No unbacked fulfillment:**
   - An order reaches `CONFIRMED` **if and only if** both payment is verified `SUCCEEDED` **and** its reservation transitioned `ACTIVE → CONFIRMED`.

These invariants are enforced at commit time by PostgreSQL `CHECK` constraints, row-level locking, and conditional `UPDATE` predicates — and continuously monitored by the `inventory_oversell_count` gauge (target: `0`).

---

## 3. Delivery Semantics (Honest Guarantees)

> We **do not** claim network-level "exactly-once delivery."

| Hop | Semantic | How Duplicates / Crashes Are Handled |
| --- | --- | --- |
| Service DB → `outbox_events` | **Atomic (same tx)** | Rollback removes both business change and event |
| Outbox Publisher → Redpanda | **At-least-once** | Publisher crash after broker ACK but before `published_at` update causes replay; idempotent Kafka producer avoids duplicates within a producer session |
| Redpanda → Consumer DB | **At-least-once + Idempotent Inbox** | `processed_events(event_id PRIMARY KEY)` inserted in the same DB tx as side effect; Kafka offset committed **only after DB commit** |
| Payment Provider → Webhook | **At-least-once + Idempotent Handler** | `webhook_deliveries(provider_event_id UNIQUE)` + conditional payment state transition; duplicates return `200 OK` no-op |
| Client → `POST /api/checkout` | **Idempotent command** | `UNIQUE(user_id, idempotency_key)` + canonical request hash returns the original order response |

---

## 4. Ordering & Version-Aware Projection Rules

1. **Per-aggregate event ordering:** Every inventory event uses `partition_key = "{store_id}:{product_id}"` and carries a strictly increasing `aggregate_version`. Outbox publishers serialize per `aggregate_id` via `pg_try_advisory_xact_lock` + head-of-line selection (`MIN(seq)` unpublished row).
2. **Stale event rejection (Catalog):**
   ```sql
   INSERT INTO catalog_products (store_id, product_id, available_qty, reserved_qty, aggregate_version, updated_at)
   VALUES ($1, $2, $3, $4, $5, now())
   ON CONFLICT (store_id, product_id) DO UPDATE
     SET available_qty     = EXCLUDED.available_qty,
         reserved_qty      = EXCLUDED.reserved_qty,
         aggregate_version = EXCLUDED.aggregate_version,
         updated_at        = now()
   WHERE EXCLUDED.aggregate_version > catalog_products.aggregate_version;
   ```
   Delivering `v5`, then `v3` (e.g., during replay or manual repair) never regresses the read model.
3. **Reset-safe versioning (`POST /api/eval/setup`):** Repeated evaluation resets increment `aggregate_version` above the previous maximum (rather than resetting back to `1`) so late events from a prior test run are cleanly ignored by Catalog.
4. **Version-safe Redis caching:** Cache entries store `{ version, fetched_at, products }`. Event-driven invalidation deletes `catalog:store:{storeId}:products`; TTL (`30s ± 5s` jitter) bounds any missed invalidation or concurrent cold-read race.

---

## 5. Read-After-Write Expectations

- **Client creates reservation → immediately reads Catalog:** Catalog may briefly show the pre-reservation count (typically <500 ms). This is intentional — the Catalog is a browsing hint, **never** the source of truth for checkout eligibility. The authoritative answer always comes from `POST /api/cart/reserve` (`201` vs `409`).
- **Client completes checkout → immediately calls `GET /api/orders/:id`:** Returns the live authoritative state from `checkout_db` (`PAYMENT_PENDING` immediately after creation, transitioning to `CONFIRMED` once the signed webhook is verified and inventory is confirmed).
- **Client retries checkout with same `Idempotency-Key`:** Guaranteed to observe the original order ID and never trigger a second charge.

---

## 6. Partition & Degradation Scenarios

| Scenario | Availability Impact | Consistency Impact | Recovery |
| --- | --- | --- | --- |
| **Redpanda down for 5 minutes** | Catalog reads: **UP** (serves slightly stale data). Reservations & Checkout initiation: **UP** (DB + outbox commit). Async confirmation via webhook→Kafka pauses. | Strong in Postgres; eventual lag grows (`outbox_lag_count`). | Once Redpanda returns, outbox drains in strict `aggregate_version` order; consumers catch up idempotently. |
| **Inventory Service down** | Catalog reads: **UP** (`200 OK`). Reservations & confirms: **503**. | Zero corruption; Checkout circuit breaker avoids cascading failure. | Orders waiting in `CONFIRMING_INVENTORY` retry/reconcile once Inventory recovers. |
| **Redis down** | Catalog reads: **UP** (falls back to `catalog_db`). Gateway uses local fallback limiter. | Zero oversell impact (Postgres unchanged). | Redis reconnects cleanly; cache warms lazily on traffic. |
| **Webhook delayed past reservation TTL** | Order initially remains `PAYMENT_PENDING`, reservation expires & stock returns to `available_qty`. | Zero oversell. Late `payment.succeeded` hits `RESERVATION_NOT_ACTIVE` → triggers refund compensation → `REFUNDED`. | Customer notified; stock integrity intact. |
| **Consumer crashes mid-message** | Temporary lag on that partition. | Zero lost or double-applied state (DB tx rolls back or inbox deduplicates). | Redelivery on restart completes once cleanly. |
