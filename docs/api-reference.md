# Blinkut Flash Sale — API Reference

Machine-readable specification: [blinkut-flash-sale.openapi.json](file:///d:/BlinkutFlashSale/docs/openapi/blinkut-flash-sale.openapi.json) (**OpenAPI 3.1.0**).

## 1. Common Headers & Error Format

- **`X-Correlation-Id`** (optional request / always echoed response): Propagated across HTTP services, logs, traces, and Redpanda headers. Generated as a UUIDv4 if absent.
- **`Authorization: Bearer <jwt>`**: Required for user-scoped endpoints (`/api/cart/reserve`, `/api/checkout`, `/api/orders/:id`, `/api/waiting-room/*`). Tokens are returned by `POST /api/eval/setup` in evaluation mode.
- **`Retry-After: <seconds>`**: **Always** returned as a positive integer on every `429 Too Many Requests` response.
- **Standard Error Envelope:**
  ```json
  {
    "error": {
      "code": "SOLD_OUT",
      "message": "Requested quantity is not available.",
      "correlation_id": "a1b2c3d4-...",
      "details": {}
    }
  }
  ```

---

## 2. Mandatory & Evaluation Endpoints (Contracts Frozen)

### 2.1 `GET /api/stores/:storeId/products`
Returns products for the requested dark store strictly from the CQRS read model (`catalog_db`) + Redis cache. Remains `200 OK` even when `inventory-service` or Redpanda is slow or down.

- **Success `200 OK`:**
  ```json
  {
    "store_id": "store-1",
    "served_from": "redis",
    "read_model_stale_ms": 120,
    "products": [
      {
        "store_id": "store-1",
        "product_id": "product-1",
        "product_name": "Festival Hot Drop Item",
        "price_paise": 49900,
        "currency": "INR",
        "total_qty": 100,
        "available_qty": 87,
        "reserved_qty": 5,
        "confirmed_qty": 8,
        "is_sold_out": false,
        "is_flash_sale": true,
        "aggregate_version": 14,
        "updated_at": "2026-12-21T14:30:00.000Z"
      }
    ]
  }
  ```
- **Errors:** `404` (store not found), `429` + `Retry-After`.

### 2.2 `POST /api/cart/reserve` *(Evaluation Hook)*
Atomically reserves inventory with TTL inside PostgreSQL.

- **Request:**
  ```json
  { "store_id": "store-1", "product_id": "product-1", "qty": 1 }
  ```
- **Success `201 Created`:**
  ```json
  { "reservation_id": "7f3a1c2e-...", "expires_at": "2026-12-21T14:35:00.000Z" }
  ```
- **Errors:**
  - `400 Bad Request` — invalid body or `qty < 1` / `qty > MAX_RESERVATION_QTY`
  - `401 Unauthorized` — missing/invalid bearer token
  - `409 Conflict` (`SOLD_OUT`) — insufficient `available_qty`
  - `429 Too Many Requests` + **`Retry-After`** header — rate limit / admission control / waiting room load shedding
  - `503 Service Unavailable` — inventory service unreachable

### 2.3 `POST /api/checkout` *(Evaluation Hook)*
Initiates the idempotent Checkout Saga for an `ACTIVE` reservation.

- **Required Header:** `Idempotency-Key: <unique-client-key>`
- **Request:**
  ```json
  { "reservation_id": "7f3a1c2e-..." }
  ```
- **Success `201 Created` (initial) / `200 OK` (idempotent replay, `Idempotency-Replayed: true`):**
  ```json
  {
    "id": "9b1d4e6f-...",
    "status": "PAYMENT_PENDING",
    "reservation_id": "7f3a1c2e-...",
    "store_id": "store-1",
    "product_id": "product-1",
    "qty": 1,
    "amount_paise": 49900,
    "currency": "INR",
    "payment_id": "2c8e0f1a-..."
  }
  ```
- **Errors:** `400` (missing `Idempotency-Key`), `401`, `403` (reservation belongs to another user), `404` (unknown reservation), `409` (`RESERVATION_EXPIRED`, `RESERVATION_NOT_ACTIVE`, `IDEMPOTENCY_KEY_CONFLICT`, or `IDEMPOTENCY_IN_PROGRESS`), `429` + `Retry-After`.

### 2.4 `POST /api/payments/webhook`
Receives signed payment webhooks. Verified against the **raw request bytes** (never re-serialized JSON).

- **Required Header:** `X-Signature: t=<unix_seconds>,v1=<hex HMAC-SHA256>`
  - Signed message: `<t>.<raw_body>`
  - Secret: `process.env.PAYMENT_WEBHOOK_SECRET` (test value `whsec_aiopen_r2_test` supplied via env, never hardcoded for prod).
  - Constant-time comparison (`crypto.timingSafeEqual`).
  - Replay protection: rejects stale (`now - t > WEBHOOK_REPLAY_WINDOW_SEC`, default `300s`) and far-future timestamps (`t - now > 60s`).
- **Success `200 OK`:**
  ```json
  { "received": true, "duplicate": false, "event_id": "evt_123" }
  ```
  Replayed valid webhook returns **`200 OK`** with `"duplicate": true` and triggers zero state changes.
- **Errors:** `400` (malformed JSON/schema), `401` (missing, malformed, expired, or invalid signature).

### 2.5 `GET /api/orders/:id` *(Evaluation Hook)*
Returns the authoritative order status from `checkout_db`. Becomes **`CONFIRMED`** once payment is verified and inventory is confirmed.

- **Success `200 OK`:** `{ "id": "...", "status": "CONFIRMED", ... }`
- **All valid statuses:** `INITIATED`, `PAYMENT_PENDING`, `RECONCILING`, `CONFIRMING_INVENTORY`, `RELEASING_INVENTORY`, `COMPENSATING_REFUND`, `CONFIRMED`, `CANCELLED`, `TIMED_OUT`, `REFUNDED`, `REFUND_FAILED`.

### 2.6 `POST /api/eval/setup` *(Flag-Gated Evaluation Hook)*
Returns **`404 Not Found`** unless `EVAL_MODE_ENABLED=true`. Optional defense-in-depth header `X-Eval-Secret` enforced when `EVAL_SETUP_SECRET` is set.

- **Request:**
  ```json
  { "store_id": "store-1", "product_id": "product-1", "stock": 100, "users": 20 }
  ```
- **Deterministic Reset Behavior (repeated calls):**
  - Scoped strictly to `(store_id, product_id)`.
  - Marks/clears prior test reservations, orders, and payments for that SKU.
  - Resets `total_qty = stock`, `available_qty = stock`, `reserved_qty = 0`, `confirmed_qty = 0`.
  - Monotonically increments `aggregate_version` (never resets to `1`) and emits `inventory.product.updated` so stale prior-run events cannot regress Catalog.
  - Clears target Redis catalog cache and waiting-room keys.
  - Mints `N` deterministic test users (`eval-user-1..N`) with valid signed JWTs.
- **Success `200 OK`:**
  ```json
  { "users": [ { "id": "eval-user-1", "token": "eyJ..." } ] }
  ```

---

## 3. Waiting Room & Operations Endpoints

- `POST /api/waiting-room/join` — Enqueues user in Redis FIFO sorted set or admits immediately with a permit token.
- `GET /api/waiting-room/status?store_id=...&product_id=...` — Returns queue position, queue length, and permit once admitted.
- `POST /api/waiting-room/release` — Releases active permit and lets the next queued user promote.
- `GET /health/live` — Liveness probe (`200 OK`).
- `GET /health/ready` — Readiness probe checking owned DB / Redis / Redpanda dependencies (`200` or `503`).
- `GET /metrics` — Prometheus exposition format (internal network only in production).
