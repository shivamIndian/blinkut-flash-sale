# Blinkut Flash Sale — Data Model & Retention Specification

Each service owns a dedicated logical PostgreSQL database and least-privilege role bootstrapped via [00-init-databases.sh](file:///d:/BlinkutFlashSale/infra/postgres/init/00-init-databases.sh). Cross-service table access is revoked at the database level.

## 1. Quantity Glossary (`inventory_db`)
| Column | Meaning |
| --- | --- |
| `total_qty` | Total allocated flash-sale units for `(store_id, product_id)` |
| `available_qty` | Units currently free to reserve |
| `reserved_qty` | Units held by `ACTIVE` (non-expired, unconfirmed) reservations |
| `confirmed_qty` | Units permanently **sold** (payment verified + reservation confirmed) |

**Database-enforced conservation invariant:**
`available_qty + reserved_qty + confirmed_qty = total_qty` and every column `>= 0`.

---

## 2. Entity-Relationship Diagrams

### 2.1 `inventory_db` (`inventory-service`)
Migration: [001_initial_schema.up.sql](file:///d:/BlinkutFlashSale/services/inventory-service/migrations/001_initial_schema.up.sql)

```mermaid
erDiagram
    inventory_items ||--o{ reservations : "allocates"
    inventory_items ||--o{ inventory_ledger : "audits"
    reservations ||--o{ inventory_ledger : "references"

    inventory_items {
        text store_id PK
        text product_id PK
        integer price_paise
        integer total_qty
        integer available_qty
        integer reserved_qty
        integer confirmed_qty
        bigint version
        integer reset_epoch
    }
    reservations {
        uuid id PK
        text store_id FK
        text product_id FK
        text user_id
        integer qty
        text status
        timestamptz expires_at
        uuid order_id
        bigint version
    }
    inventory_ledger {
        bigserial id PK
        text store_id FK
        text product_id FK
        uuid reservation_id FK
        text operation
        integer delta_available
        integer delta_reserved
        integer delta_confirmed
        bigint aggregate_version
    }
    outbox_events {
        bigserial seq PK
        uuid event_id UK
        text aggregate_type
        text aggregate_id
        bigint aggregate_version
        text event_type
        timestamptz published_at
    }
```

### 2.2 `catalog_db` (`catalog-service`)
Migration: [001_initial_schema.up.sql](file:///d:/BlinkutFlashSale/services/catalog-service/migrations/001_initial_schema.up.sql)

```mermaid
erDiagram
    catalog_stores ||--o{ catalog_products : "stocks"

    catalog_stores {
        text store_id PK
        text store_name
        boolean is_active
    }
    catalog_products {
        text store_id PK,FK
        text product_id PK
        integer total_qty
        integer available_qty
        integer reserved_qty
        integer confirmed_qty
        boolean is_sold_out
        bigint aggregate_version
        uuid last_event_id
    }
    processed_events {
        uuid event_id PK
        text consumer_group
        text topic
        integer partition_id
        bigint msg_offset
    }
    projection_checkpoints {
        text consumer_group PK
        text topic PK
        integer partition_id PK
        bigint last_offset
    }
```

### 2.3 `checkout_db` (`checkout-service`)
Migration: [001_initial_schema.up.sql](file:///d:/BlinkutFlashSale/services/checkout-service/migrations/001_initial_schema.up.sql)

```mermaid
erDiagram
    orders ||--o{ order_state_transitions : "records"
    orders ||--o{ idempotency_keys : "replays"

    orders {
        uuid id PK
        text user_id
        uuid reservation_id UK
        text idempotency_key
        uuid payment_id UK
        text payment_idempotency_key UK
        text status
        timestamptz payment_timeout_at
        bigint version
    }
    order_state_transitions {
        bigserial id PK
        uuid order_id FK
        text from_status
        text to_status
        text reason
        uuid trigger_event_id
    }
    idempotency_keys {
        bigserial id PK
        text user_id
        text idempotency_key
        text endpoint
        char request_hash
        text state
        uuid order_id FK
        timestamptz expires_at
    }
    outbox_events {
        bigserial seq PK
        uuid event_id UK
        text aggregate_id
        bigint aggregate_version
        timestamptz published_at
    }
    processed_events {
        uuid event_id PK
        text consumer_group
        text topic
    }
```

### 2.4 `payment_db` (`payment-service`)
Migration: [001_initial_schema.up.sql](file:///d:/BlinkutFlashSale/services/payment-service/migrations/001_initial_schema.up.sql)

```mermaid
erDiagram
    payments ||--o{ payment_refunds : "compensates"
    payments ||--o{ webhook_deliveries : "receives"
    payments ||--o{ outbound_webhook_jobs : "emits"

    payments {
        uuid id PK
        uuid order_id UK
        text payment_idempotency_key UK
        text provider_ref UK
        text status
        bigint version
    }
    payment_refunds {
        uuid id PK
        uuid payment_id FK
        text compensation_type
        text refund_idempotency_key UK
        text status
    }
    webhook_deliveries {
        bigserial id PK
        text provider_event_id UK
        uuid payment_id FK
        text processing_status
        char payload_sha256
    }
    outbound_webhook_jobs {
        uuid id PK
        uuid payment_id FK
        text provider_event_id UK
        text status
        timestamptz scheduled_at
    }
    outbox_events {
        bigserial seq PK
        uuid event_id UK
        text aggregate_id
        bigint aggregate_version
        timestamptz published_at
    }
```

### 2.5 `notification_db` (`notification-worker`)
Migration: [001_initial_schema.up.sql](file:///d:/BlinkutFlashSale/services/notification-worker/migrations/001_initial_schema.up.sql)

```mermaid
erDiagram
    notifications {
        uuid id PK
        uuid source_event_id
        uuid order_id
        text channel
        text template_type
        text status
    }
    processed_events {
        uuid event_id PK
        text consumer_group
        text topic
    }
    outbox_events {
        bigserial seq PK
        uuid event_id UK
        text aggregate_id
        bigint aggregate_version
        timestamptz published_at
    }
```

---

## 3. Aggregate Versioning & Event Ordering Rules

- **Strict monotonic `aggregate_version` per aggregate:**
  - `inventory_item` aggregate ID: **`{store_id}:{product_id}`**. Every reservation create, confirm, release, expire, or product seed/reset increments `inventory_items.version` by `1` inside the same transaction.
  - `order` aggregate ID: **`{order_id}`**. Every order saga state transition increments `orders.version` by `1`.
  - `payment` aggregate ID: **`{payment_id}`**. Every payment/refund transition increments `payments.version` by `1`.
  - `notification` aggregate ID: **`{notification_id}`**.
- **DB-enforced uniqueness:** Every `outbox_events` table carries `UNIQUE (aggregate_type, aggregate_id, aggregate_version)` making duplicate or forked version numbers impossible at commit time.
- **Reset safety:** `POST /api/eval/setup` never resets `inventory_items.version` back to `1`; it increments `version = inventory_items.version + 1` and bumps `reset_epoch = inventory_items.reset_epoch + 1`, so any lingering pre-reset event is rejected by Catalog's `WHERE EXCLUDED.aggregate_version > catalog_products.aggregate_version` guard.

---

## 4. Idempotency & Data Retention Policy

| Table | Database | Retention | Purge / Archival Strategy |
| --- | --- | --- | --- |
| `idempotency_keys` | `checkout_db` | **24 hours** (configurable `IDEMPOTENCY_TTL_HOURS`) | Scheduled batched `DELETE WHERE expires_at < now()` (index: `idx_idempotency_expires`). Completed keys past TTL may be safely purged while `orders(user_id, idempotency_key)` keeps permanent DB uniqueness for order lifetime. |
| `webhook_deliveries` | `payment_db` | **30 days** hot (`raw_payload` scrubbed after 30d or archived) | Batched purge/archive by `idx_webhook_deliveries_retention`; `provider_event_id` dedup window far exceeds provider retry window (24h). |
| `outbox_events` | `inventory_db`, `checkout_db`, `payment_db`, `notification_db` | **7 days** after `published_at IS NOT NULL` | Never delete unpublished rows. Purge published rows via partial index `WHERE published_at IS NOT NULL` after broker retention confirmation. |
| `processed_events` | `catalog_db`, `checkout_db`, `notification_db` | **14 days** (must exceed Redpanda topic retention for safe replay) | Align with Redpanda topic retention (`7 days` default) so redelivered messages are always deduplicated. |
| `inventory_ledger` | `inventory_db` | **1 year** (or cold archive) | Append-only financial/inventory audit trail. |
| `orders`, `order_state_transitions`, `payments`, `payment_refunds` | `checkout_db`, `payment_db` | Permanent / policy archive (e.g., 7 years for accounting) | Never auto-deleted. |
| `reservations` | `inventory_db` | `ACTIVE` kept until transitioned; terminal rows retained **30 days** hot | Keep `CONFIRMED` order links for audit; archive old `EXPIRED`/`RELEASED` rows. |
| `notifications` | `notification_db` | **90 days** hot | Batched archival by `created_at`. |
| Redpanda Topics | Broker | **7 days** (`.dlq` topics: **30 days**) | Enables projection rebuilds and DLQ triage. |

---

## 5. Key Indexes Rationale

- **Partial expiry index (`idx_reservations_active_expiry`)**: Keeps expiry sweeper scans tiny regardless of millions of historical `CONFIRMED`/`EXPIRED` rows.
- **Partial outbox index (`idx_*_outbox_unpublished`)**: Publisher scans only unpublished rows ordered by `(aggregate_id, seq ASC)` for O(log N) head-of-line selection.
- **Partial saga & timeout indexes (`idx_orders_pending_timeout`, `idx_orders_active_saga`)**: Keeps reconciliation worker cheap under high order volume.
- **Partial unique confirmation index (`uq_reservations_confirmed_order_id`)**: Enforces 1:1 order-to-confirmed-reservation mapping directly in PostgreSQL.
- **Generated column (`catalog_products.is_sold_out`)**: Zero risk of `available_qty = 0` drifting from `is_sold_out`.
