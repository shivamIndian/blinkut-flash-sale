# Blinkut Flash Sale — Event Catalog & Messaging Contracts

Machine-readable specification: [blinkut-flash-sale.asyncapi.json](file:///d:/BlinkutFlashSale/docs/asyncapi/blinkut-flash-sale.asyncapi.json) (**AsyncAPI 3.0.0**).
Individual JSON Schemas (Draft 2020-12): `docs/schemas/events/*.schema.json`.

> **Delivery Guarantee:** All events use **at-least-once delivery** with Transactional Outbox publishing (committed inside the same PostgreSQL transaction as business state) and idempotent Inbox processing (`processed_events` committed **before** Kafka offset commit). We do not claim network-level exactly-once delivery.

---

## 1. Common Event Envelope

Schema: [event-envelope.schema.json](file:///d:/BlinkutFlashSale/docs/schemas/events/event-envelope.schema.json)

| Field | Type | Description |
| --- | --- | --- |
| `event_id` | UUID | Globally unique event identifier (used as Inbox dedup key) |
| `event_type` | string | Dot-delimited event name (e.g., `inventory.reservation.created`) |
| `event_version` | integer | Schema version (starts at `1`) |
| `aggregate_type` | string | `inventory_item`, `order`, `payment`, or `notification` |
| `aggregate_id` | string | `{store_id}:{product_id}`, `{order_id}`, `{payment_id}`, or `{notification_id}` |
| `aggregate_version` | integer | Strictly monotonic per-aggregate sequence number |
| `occurred_at` | RFC 3339 | Event creation timestamp (UTC) |
| `correlation_id` | string | End-to-end request correlation ID |
| `trace_id` | string \| null | OpenTelemetry W3C trace ID |
| `producer` | string | Originating service name |
| `payload` | object | Event-specific typed payload (validated strictly with `additionalProperties: false`) |

---

## 2. Complete Domain Event Matrix

| Event Name | Ver | Topic | Producer | Consumers (Group) | Aggregate Key (`aggregate_id`) | Partition Key | Ordering Requirement | Idempotency Strategy | Retry & Recovery |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| `inventory.product.updated` | 1 | `inventory.events` | `inventory-service` | `catalog-service` (`catalog-projector`) | `{store_id}:{product_id}` | `{store_id}:{product_id}` | Strict monotonic per SKU | Inbox `event_id` + `WHERE EXCLUDED.aggregate_version > current` | Outbox backoff retry; consumer 3× exp backoff → `inventory.events.dlq` |
| `inventory.reservation.created` | 1 | `inventory.events` | `inventory-service` | `catalog-service` (`catalog-projector`) | `{store_id}:{product_id}` | `{store_id}:{product_id}` | Strict monotonic per SKU | Inbox `event_id` + version-guarded upsert | Outbox retry; consumer 3× → DLQ |
| `inventory.reservation.confirmed` | 1 | `inventory.events` | `inventory-service` | `catalog-service` (`catalog-projector`) | `{store_id}:{product_id}` | `{store_id}:{product_id}` | Strict monotonic per SKU | Inbox `event_id` + version-guarded upsert | Outbox retry; consumer 3× → DLQ |
| `inventory.reservation.released` | 1 | `inventory.events` | `inventory-service` | `catalog-service` (`catalog-projector`), `checkout-service` (`checkout-expiry-listener`) | `{store_id}:{product_id}` | `{store_id}:{product_id}` | Strict monotonic per SKU | Inbox `event_id` + version guard / order state guard | Outbox retry; consumer 3× → DLQ |
| `inventory.reservation.expired` | 1 | `inventory.events` | `inventory-service` | `catalog-service` (`catalog-projector`), `checkout-service` (`checkout-expiry-listener`) | `{store_id}:{product_id}` | `{store_id}:{product_id}` | Strict monotonic per SKU | Inbox `event_id` + version guard / order state guard | Outbox retry; consumer 3× → DLQ |
| `order.created` | 1 | `order.events` | `checkout-service` | Audit / observability consumers (extensible) | `{order_id}` | `{order_id}` | Strict per order | Inbox `event_id` | Outbox retry; consumer 3× → `order.events.dlq` |
| `order.confirmed` | 1 | `order.events` | `checkout-service` | `notification-worker` (`notification-worker`) | `{order_id}` | `{order_id}` | Strict per order | Inbox `event_id` + `UNIQUE(order_id, template_type, channel)` | Outbox retry; consumer 3× → `order.events.dlq` |
| `order.cancelled` | 1 | `order.events` | `checkout-service` | `notification-worker` (`notification-worker`) | `{order_id}` | `{order_id}` | Strict per order | Inbox `event_id` + `UNIQUE(order_id, template_type, channel)` | Outbox retry; consumer 3× → `order.events.dlq` |
| `order.timed_out` | 1 | `order.events` | `checkout-service` | `notification-worker` (`notification-worker`) | `{order_id}` | `{order_id}` | Strict per order | Inbox `event_id` + `UNIQUE(order_id, template_type, channel)` | Outbox retry; consumer 3× → `order.events.dlq` |
| `order.compensation_started` | 1 | `order.events` | `checkout-service` | Observability / audit | `{order_id}` | `{order_id}` | Strict per order | Inbox `event_id` | Outbox retry; consumer 3× → `order.events.dlq` |
| `order.refunded` | 1 | `order.events` | `checkout-service` | `notification-worker` (`notification-worker`) | `{order_id}` | `{order_id}` | Strict per order | Inbox `event_id` + `UNIQUE(order_id, template_type, channel)` | Outbox retry; consumer 3× → `order.events.dlq` |
| `payment.initiated` | 1 | `payment.events` | `payment-service` | Audit / observability | `{payment_id}` | `{order_id}` | Strict per order/payment | Inbox `event_id` | Outbox retry; consumer 3× → `payment.events.dlq` |
| `payment.succeeded` | 1 | `payment.events` | `payment-service` | `checkout-service` (`checkout-saga`) | `{payment_id}` | `{order_id}` | Strict per order/payment | Inbox `event_id` + order conditional state transition | Outbox retry; consumer 3× → `payment.events.dlq`; timeout reconciler backup |
| `payment.failed` | 1 | `payment.events` | `payment-service` | `checkout-service` (`checkout-saga`) | `{payment_id}` | `{order_id}` | Strict per order/payment | Inbox `event_id` + order conditional state transition | Outbox retry; consumer 3× → `payment.events.dlq` |
| `payment.refunded` | 1 | `payment.events` | `payment-service` | `checkout-service` (`checkout-saga`), `notification-worker` (`notification-payment-worker`) | `{payment_id}` | `{order_id}` | Strict per order/payment | Inbox `event_id` + `UNIQUE(order_id, template_type, channel)` | Outbox retry; consumer 3× → `payment.events.dlq` |
| `notification.dispatched` | 1 | `notification.events` | `notification-worker` | Audit / observability | `{notification_id}` | `{order_id}` | Per order | Inbox `event_id` | Outbox retry |

---

## 3. Event Ordering Guarantee (Concurrent Outbox Publishers)

1. All inventory mutations for a given SKU emit with `aggregate_id = "{store_id}:{product_id}"` and `partition_key = "{store_id}:{product_id}"`, guaranteeing all events for that SKU land in the same Redpanda partition.
2. Concurrent outbox publisher workers select **only the oldest unpublished row per `aggregate_id`** (`DISTINCT ON (aggregate_id) ... ORDER BY aggregate_id, seq ASC`) while holding `pg_try_advisory_xact_lock(hashtext(aggregate_id))`.
3. Redpanda producer uses `acks = all` and `idempotent = true`.
4. `published_at` is set **only after** broker ACK; if publishing fails, `attempts` increments and `next_attempt_at` uses exponential backoff (capped at `30s`) while blocking later versions for that aggregate only (other SKUs proceed unobstructed).

---

## 4. Dead-Letter Queue & Replay Procedure

- **DLQ Topics:** `inventory.events.dlq`, `order.events.dlq`, `payment.events.dlq`.
- **Schema:** [dlq.envelope.v1.schema.json](file:///d:/BlinkutFlashSale/docs/schemas/events/dlq.envelope.v1.schema.json) captures `original_topic`, `original_partition`, `original_offset`, `original_event_id`, `consumer_group`, `error_message`, `attempts`, `correlation_id`, `failed_at`, and `raw_message`.
- **Retry Policy:** 3 consumer attempts with exponential backoff (`200ms`, `1s`, `3s`). Transient DB connection errors retry; schema/poison-pill errors route directly to DLQ after max attempts and increment `dlq_messages_total`, committing the source offset so the partition never stalls.
- **Replay Strategy:**
  - *Catalog Rebuild:* Truncate `catalog_products`, `processed_events`, and `projection_checkpoints` in `catalog_db`, reset `catalog-projector` consumer group offsets to `earliest`, and restart consumer. Version-aware upserts restore exact state and invalidate Redis.
  - *DLQ Replay:* After deploying a fix, a replay CLI reads messages from `<topic>.dlq` and republishes `raw_message` to `<topic>` preserving `original_key` and `event_id` (downstream Inbox deduplicates safely).
