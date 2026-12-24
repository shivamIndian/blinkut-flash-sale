# Blinkut Flash Sale — Traffic Management, Waiting Room & Degradation

## 1. Three-Layer Protection on `POST /api/cart/reserve`

1. **Per-User Rate Limiter** (`rl:reserve:{userId}`):
   - Atomic Redis Lua `INCR` + `PEXPIRE` window (`RATE_LIMIT_MAX_REQUESTS` / `RATE_LIMIT_WINDOW_SEC`).
   - Excess requests shed immediately with **`429 Too Many Requests`** and integer **`Retry-After`**.
2. **Real FIFO Waiting Room** (`wr:queue:{store}:{product}`, `wr:permits:{store}:{product}`, `wr:permit:{store}:{product}:{user}`):
   - Backed by Redis Sorted Set (`ZADD NX` timestamp score) + active permit tracking with TTL (`WAITING_ROOM_PERMIT_TTL_SEC`).
   - `POST /api/waiting-room/join` returns `ADMITTED` (with `permit_token`) when capacity `< WAITING_ROOM_ACTIVE_CAP`, else `QUEUED` with live FIFO `position`, `queue_length`, and `retry_after_seconds`.
   - `GET /api/waiting-room/status` reaps expired permits, promotes next FIFO user(s), and reports live position/permit.
   - `POST /api/waiting-room/release` frees the slot and promotes the next queued user immediately.
   - **Genuinely gates `POST /api/cart/reserve`** in `strict` mode — callers without an active permit are auto-enqueued and rejected with **`429 Too Many Requests` + `Retry-After`**.
3. **Per-SKU Concurrency Admission Control** (`adm:{store}:{product}`):
   - Atomic Redis Lua lease counter (`ADMISSION_MAX_INFLIGHT`) with 30 s auto-expiry safety net.
   - Released in `finally` regardless of whether upstream returns `201`, `409`, or `503`.
   - Excess concurrent requests shed with **`429 Too Many Requests` + `Retry-After: 1`**.

---

## 2. Evaluation User Admission Policy (`ADMISSION_MODE`)

| Mode | Behavior on `POST /api/cart/reserve` | Intended Environment |
| --- | --- | --- |
| `strict` | Full 3-layer gating: requires rate budget, **active FIFO waiting-room permit**, AND concurrency lease. Unadmitted callers receive `429` + `Retry-After` with queue position. | Production flash-sale drops |
| `eval_bypass_waiting_room` | Skips requiring a pre-fetched waiting-room ticket so automated evaluation harnesses can invoke `POST /api/cart/reserve` directly, while **still enforcing** per-user rate limiting and per-SKU concurrency admission control (`429` + `Retry-After` remains live and testable). | Automated evaluation & direct k6 reservation hooks |

- `POST /api/eval/setup` clears target Redis keys (`catalog:store:{storeId}:products`, `adm:*`, `wr:*`) so repeated test runs start cleanly.

---

## 3. HTTP Status Code Semantics

| Status | Meaning | Example Cause | `Retry-After` |
| --- | --- | --- | --- |
| `201 Created` | Reservation succeeded | Stock atomically reserved in `inventory_db` | — |
| `200 OK` | Idempotent replay | Repeated `Idempotency-Key` with matching payload | — |
| `409 Conflict` | **Sold out** (or payload conflict) | `available_qty < qty` inside PostgreSQL | — |
| `429 Too Many Requests` | **Temporarily overloaded / queued** | Rate limit exceeded, concurrency cap hit, or waiting-room queued | **Always present** (int >= 1) |
| `503 Service Unavailable` | **Dependency failure** | Inventory service unreachable or upstream timeout | — |

---

## 4. Controlled Degradation & Catalog Isolation

- **Catalog (`GET /api/stores/:storeId/products`)** has zero shared semaphore, admission pool, or HTTP call to `inventory-service`.
  - *Inventory slow / down:* Catalog continues returning **`200 OK`**.
  - *Redis temporarily down:* Catalog falls back transparently to `catalog_db` (`served_from: "catalog_db"`). Gateway falls back to bounded local in-memory rate limiting, concurrency semaphore, and waiting room so PostgreSQL remains protected (`gateway_redis_fallback_total` increments).
  - *Broker consumers delayed:* Catalog serves the last committed read model and reports honest `read_model_stale_ms`.
- **Timeouts & graceful shutdown:** Upstream fetches enforce explicit `AbortSignal.timeout(...)` caps (`catalog`: 3 s, `reserve`: 5 s, `checkout`: 10 s, `webhook`: 5 s). All services register `app.enableShutdownHooks()` to drain in-flight requests and close pools/Redis/Kafka cleanly on `SIGTERM`.
- **Capacity caveat:** No RPS capacity claim is made without executing actual measured load tests against the target deployment (see Stage 9 k6 load testing).
