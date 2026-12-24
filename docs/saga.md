# Blinkut Flash Sale — Saga Transitions, Idempotency & Critical Workflow Diagrams

## 1. Allowed State Transitions

### 1.1 Inventory Reservation (`inventory_db.reservations`)
| From | Allowed To | Trigger | Guard | Side Effect |
| --- | --- | --- | --- | --- |
| *(none)* | `ACTIVE` | `POST /api/cart/reserve` | `inventory_items.available_qty >= qty` | `available -= qty`, `reserved += qty`, `version += 1`, outbox `inventory.reservation.created` |
| `ACTIVE` | `CONFIRMED` | Checkout Saga confirm | `status = 'ACTIVE' AND expires_at > now()` | `reserved -= qty`, `confirmed += qty`, `version += 1`, outbox `inventory.reservation.confirmed` |
| `ACTIVE` | `RELEASED` | Payment failed / timeout / pre-payment cancel | `status = 'ACTIVE'` | `reserved -= qty`, `available += qty`, `version += 1`, outbox `inventory.reservation.released` |
| `ACTIVE` | `EXPIRED` | Expiry sweeper or lazy check | `status = 'ACTIVE' AND expires_at <= now()` | `reserved -= qty`, `available += qty`, `version += 1`, outbox `inventory.reservation.expired` |
| `CONFIRMED` / `RELEASED` / `EXPIRED` | *(terminal)* | — | Immutable | Duplicate confirm for same `order_id` is idempotent no-op |

### 1.2 Order Saga (`checkout_db.orders`)
| From | Allowed To | Trigger |
| --- | --- | --- |
| *(none)* | `INITIATED` | `POST /api/checkout` (stores `Idempotency-Key` + `request_hash`) |
| `INITIATED` | `PAYMENT_PENDING` | Reservation validated `ACTIVE` + Payment intent created |
| `INITIATED` | `CANCELLED` | Reservation invalid / expired / rejected |
| `PAYMENT_PENDING` | `CONFIRMING_INVENTORY` | Verified `payment.succeeded` |
| `PAYMENT_PENDING` | `RELEASING_INVENTORY` | Verified `payment.failed` |
| `PAYMENT_PENDING` | `RECONCILING` | `now() >= payment_timeout_at` |
| `RECONCILING` | `CONFIRMING_INVENTORY` | Payment Service reports `SUCCEEDED` |
| `RECONCILING` | `RELEASING_INVENTORY` | Payment Service reports `FAILED` or `TIMED_OUT` |
| `CONFIRMING_INVENTORY` | `CONFIRMED` | Inventory confirm returned `CONFIRMED` |
| `CONFIRMING_INVENTORY` | `COMPENSATING_REFUND` | Inventory confirm failed (`EXPIRED` / `RELEASED`) |
| `RELEASING_INVENTORY` | `CANCELLED` | Inventory released due to payment failure |
| `RELEASING_INVENTORY` | `TIMED_OUT` | Inventory released due to payment timeout |
| `COMPENSATING_REFUND` | `REFUNDED` | Payment Service refund/void succeeded |
| `COMPENSATING_REFUND` | `REFUND_FAILED` | Max refund retries exceeded (P1 manual alert) |

### 1.3 Payment (`payment_db.payments`)
| From | Allowed To | Trigger |
| --- | --- | --- |
| *(none)* | `INITIATED` | Internal create payment intent (`payment_idempotency_key` unique) |
| `INITIATED` | `PENDING` | Mock provider accepted intent & queued async webhook job |
| `PENDING` | `SUCCEEDED` | Verified `payment.succeeded` webhook |
| `PENDING` | `FAILED` | Verified `payment.failed` webhook |
| `PENDING` | `TIMED_OUT` | Provider reconciliation timeout |
| `INITIATED` / `PENDING` | `VOIDED` | Compensation before capture |
| `SUCCEEDED` | `REFUNDED` | Late-payment compensation after reservation expiry/release |

---

## 2. Idempotency & Timeout Policies

- **Checkout `Idempotency-Key`:** Scoped by `(user_id, idempotency_key, endpoint)` in `checkout_db.idempotency_keys` with SHA-256 `request_hash`.
  - Same key + same hash + `COMPLETED` → returns cached `{ status, body }` with `Idempotency-Replayed: true`.
  - Same key + different hash → `409 Conflict` (`IDEMPOTENCY_KEY_CONFLICT`).
  - Same key + `IN_PROGRESS` (active lease) → `409 Conflict` (`IDEMPOTENCY_IN_PROGRESS`) with retry hint; stale leases older than `30s` can be safely reclaimed.
  - Only deterministic `2xx`/`4xx` responses are persisted as `COMPLETED`; unexpected `5xx` crashes never poison the key permanently.
  - **Retention:** `24 hours` hot in `idempotency_keys`; `orders(user_id, idempotency_key)` keeps DB-level uniqueness permanently.
- **Payment Initiation Key:** `checkout-{order_id}` passed to Payment Service so retries never create duplicate charges.
- **Refund/Void Key:** `refund-{order_id}-{compensation_type}` ensures late-payment compensation executes at most once.
- **Payment Timeout Policy:** Default `PAYMENT_TIMEOUT_SECONDS=120`. When `payment_timeout_at` elapses while order is `PAYMENT_PENDING`, the reconciliation worker transitions order to `RECONCILING`, queries Payment Service authoritative status, and either proceeds to `CONFIRMING_INVENTORY` (if actually paid) or `RELEASING_INVENTORY → TIMED_OUT` (if unpaid/timed out). Any `payment.succeeded` arriving *after* release triggers `COMPENSATING_REFUND → REFUNDED`.

---

## 3. Critical Workflow Sequence Diagrams

### 3.1 Duplicate Signed Webhook Handling
```mermaid
sequenceDiagram
    participant P as Mock Provider
    participant GW as API Gateway
    participant PAY as Payment Service
    participant DB as payment_db

    P->>GW: POST /api/payments/webhook (evt_1, X-Signature)
    GW->>PAY: Raw Buffer + X-Signature
    PAY->>PAY: Verify timestamp + timingSafeEqual(HMAC)
    PAY->>DB: BEGIN TX
    PAY->>DB: INSERT webhook_deliveries (evt_1, PROCESSED)
    PAY->>DB: UPDATE payments SET status='SUCCEEDED' WHERE status='PENDING'
    PAY->>DB: INSERT outbox_events (payment.succeeded)
    PAY->>DB: COMMIT
    PAY-->>P: 200 OK { received: true, duplicate: false }

    P->>GW: Retry POST /api/payments/webhook (evt_1, X-Signature)
    GW->>PAY: Raw Buffer + X-Signature
    PAY->>PAY: Verify timestamp + timingSafeEqual(HMAC)
    PAY->>DB: INSERT webhook_deliveries (evt_1) ON CONFLICT DO NOTHING -> 0 rows
    PAY-->>P: 200 OK { received: true, duplicate: true }
```

### 3.2 Payment Timeout Reconciliation
```mermaid
sequenceDiagram
    participant REC as Reconciliation Worker
    participant CHK as checkout_db
    participant PAY as Payment Service
    participant INV as Inventory Service
    participant RP as Redpanda

    REC->>CHK: SELECT orders WHERE status='PAYMENT_PENDING' AND payment_timeout_at<=now() FOR UPDATE SKIP LOCKED
    REC->>CHK: UPDATE order -> RECONCILING
    REC->>PAY: GET internal payment status (payment_idempotency_key)
    alt Payment actually SUCCEEDED (lost webhook)
        PAY-->>REC: SUCCEEDED
        REC->>CHK: UPDATE order -> CONFIRMING_INVENTORY
        REC->>INV: Confirm reservation
        alt ACTIVE
            INV-->>REC: 200 CONFIRMED
            REC->>CHK: Order -> CONFIRMED + outbox order.confirmed
        else EXPIRED
            INV-->>REC: 409 RESERVATION_EXPIRED
            REC->>CHK: Order -> COMPENSATING_REFUND
            REC->>PAY: Refund (idempotent)
            REC->>CHK: Order -> REFUNDED + outbox order.refunded
        end
    else Payment still PENDING / FAILED / TIMED_OUT
        PAY-->>REC: TIMED_OUT (provider marks void/expired)
        REC->>CHK: UPDATE order -> RELEASING_INVENTORY
        REC->>INV: Release reservation (idempotent)
        INV-->>REC: 200 RELEASED (or already EXPIRED)
        REC->>CHK: Order -> TIMED_OUT + outbox order.timed_out
    end
    REC-->>RP: Outbox publishes terminal event
```

### 3.3 Evaluation Reset & Catalog Version Isolation
```mermaid
sequenceDiagram
    participant T as Evaluator / k6
    participant GW as API Gateway
    participant INV as Inventory Service
    participant R as Redis
    participant RP as Redpanda
    participant CAT as Catalog Service

    T->>GW: POST /api/eval/setup { store_id, product_id, stock, users }
    alt EVAL_MODE_ENABLED != true
        GW-->>T: 404 Not Found
    else EVAL_MODE_ENABLED == true
        GW->>INV: Internal deterministic reset (stock, store, product)
        INV->>INV: TX: clear SKU test reservations; upsert stock; version=version+1; epoch=epoch+1; outbox inventory.product.updated
        GW->>R: Clear catalog:store:{storeId}:products & wr:*:{storeId}:{productId}
        GW->>GW: Mint N signed JWTs (eval-user-1..N)
        GW-->>T: 200 OK { users: [{ id, token }] }
        INV-->>RP: Publish inventory.product.updated (higher aggregate_version)
        RP-->>CAT: Upsert where incoming.version > current.version + invalidate Redis
    end
```

### 3.4 Notification Dispatch & DLQ Fallback
```mermaid
sequenceDiagram
    participant RP as Redpanda (order.events)
    participant N as Notification Worker
    participant DB as notification_db
    participant DLQ as order.events.dlq

    RP->>N: Deliver order.confirmed (event_id)
    N->>DB: BEGIN TX
    N->>DB: INSERT processed_events (event_id) ON CONFLICT DO NOTHING
    alt Already processed
        DB-->>N: 0 rows
        N->>DB: COMMIT
        N->>RP: Commit offset (no-op)
    else New event
        N->>DB: INSERT notifications (UNIQUE order_id, template_type, channel)
        N->>DB: INSERT outbox_events (notification.dispatched)
        N->>DB: COMMIT
        N->>RP: Commit offset
    end
    Note over N,DLQ: If processing throws after 3 exponential retries
    N->>DLQ: Publish dlq.envelope.v1 (raw_message + error metadata)
    N->>RP: Commit offset so partition continues
```
