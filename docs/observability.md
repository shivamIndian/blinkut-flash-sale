# Blinkut Flash Sale — Observability Stack

## Components (Wired in `docker-compose.yml`)
- **OpenTelemetry Collector** (`4317` gRPC, `4318` HTTP, `8889` prom exporter): [otel-collector.yaml](file:///d:/BlinkutFlashSale/infra/observability/otel-collector.yaml)
- **Prometheus** (`9090`): [prometheus.yml](file:///d:/BlinkutFlashSale/infra/observability/prometheus.yml) + [alerts.yml](file:///d:/BlinkutFlashSale/infra/observability/alerts.yml)
- **Loki** (`3100`) & **Promtail** (`9080`): [loki-config.yml](file:///d:/BlinkutFlashSale/infra/observability/loki-config.yml) + [promtail-config.yml](file:///d:/BlinkutFlashSale/infra/observability/promtail-config.yml)
- **Grafana** (`http://localhost:3007`): Provisioned datasources + [blinkut-flash-sale.json](file:///d:/BlinkutFlashSale/infra/observability/grafana/provisioning/dashboards/blinkut-flash-sale.json)

## Propagated Context Fields
Every service emits structured JSON logs (Pino, sensitive fields redacted) with:
`correlation_id`, `request_id`, `trace_id`, and where available `order_id`, `reservation_id`, `event_id`, `user_id`.

## Emitted Metrics (RED + Business)
- **RED:** `http_requests_total`, `http_request_duration_seconds`, `db_query_duration_seconds`
- **Inventory:** `inventory_oversell_count` (must = `0`), `inventory_reservations_total{outcome}`, `inventory_sold_out_total`, `inventory_confirmed_total`, `inventory_released_total`, `inventory_expired_total`, `inventory_active_reservations`
- **Payments:** `payments_total{outcome}`, `payment_duplicate_webhooks_total`, `payment_webhook_signature_failures_total`, `payment_refunds_total{type}`
- **Messaging:** `outbox_lag_count`, `outbox_oldest_age_seconds`, `outbox_published_total`, `outbox_failed_total`, `consumer_messages_total`, `consumer_retries_total`, `dlq_messages_total`, `consumer_lag`
- **Catalog & Cache:** `catalog_cache_hits_total`, `catalog_cache_misses_total`, `catalog_cache_errors_total`, `catalog_cache_invalidations_total`, `catalog_projection_gap_total`
- **Traffic Control:** `gateway_rate_limit_shed_total`, `gateway_admission_shed_total{reason}`, `gateway_admission_inflight`, `waiting_room_queue_length`, `waiting_room_admitted_total`, `waiting_room_released_total`, `gateway_redis_fallback_total`

## Alert Rules
Defined in [alerts.yml](file:///d:/BlinkutFlashSale/infra/observability/alerts.yml), including **P0 `InventoryOversellDetected`**, `CheckoutErrorRateHigh`, `CheckoutLatencyP99High`, `PaymentFailureSpike`, `WebhookSignatureFailuresSpike`, `OutboxLagHigh`, `DlqMessagesDetected`, `CatalogSequenceGapDetected`, `GatewayRedisFallbackActive`, and `WaitingRoomQueueBacklog`.
