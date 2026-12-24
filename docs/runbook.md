# Blinkut Flash Sale — Operational Runbook

## 1. P0 — `InventoryOversellDetected` (`inventory_oversell_count > 0`)
1. **Immediate containment:** Reduce `ADMISSION_MAX_INFLIGHT` or disable checkout for the affected SKU.
2. **Verify authoritative DB invariants (`inventory_db`):**
   ```sql
   WITH res_agg AS (
     SELECT store_id, product_id,
            COALESCE(SUM(qty) FILTER (WHERE status = 'ACTIVE'), 0) AS active_qty,
            COALESCE(SUM(qty) FILTER (WHERE status = 'CONFIRMED'), 0) AS confirmed_sum
       FROM reservations GROUP BY store_id, product_id
   )
   SELECT i.store_id, i.product_id, i.total_qty, i.available_qty, i.reserved_qty, i.confirmed_qty,
          r.active_qty, r.confirmed_sum
     FROM inventory_items i
     LEFT JOIN res_agg r ON r.store_id = i.store_id AND r.product_id = i.product_id
    WHERE i.confirmed_qty + COALESCE(r.active_qty, 0) > i.total_qty
       OR i.available_qty < 0
       OR i.available_qty + i.reserved_qty + i.confirmed_qty <> i.total_qty;
   ```
3. Inspect `inventory_ledger` for the affected `(store_id, product_id)` ordered by `aggregate_version ASC`.

## 2. P1 — `CheckoutErrorRateHigh` / `PaymentFailureSpike`
1. Query AI Ops MCP Server:
   ```bash
   curl -s -X POST http://localhost:3006/tools/diagnose_incident \
     -H 'content-type: application/json' \
     -d '{"question":"Why did checkout errors spike?"}' | jq
   ```
2. Check `/health/ready` across `inventory-service`, `checkout-service`, `payment-service`.
3. Inspect stuck orders in `checkout_db`:
   ```sql
   SELECT status, COUNT(*) FROM orders GROUP BY status ORDER BY COUNT(*) DESC;
   ```
4. Trigger safe reconciliation if needed: `POST http://checkout-service:3003/internal/saga/reconcile` (with `X-Internal-Service-Token`).

## 3. P1 — `WebhookSignatureFailuresSpike`
- Verify `PAYMENT_WEBHOOK_SECRET` matches between sender and `payment-service`.
- Verify NTP clock synchronization across hosts (replay window default `300s`, future skew `60s`).
- Confirm no reverse proxy is re-serializing JSON before forwarding to `/api/payments/webhook`.

## 4. P2 — `OutboxLagHigh` / `DlqMessagesDetected` / `CatalogSequenceGapDetected`
1. Inspect outbox backlog:
   ```sql
   SELECT topic, COUNT(*), MIN(occurred_at), MAX(attempts)
     FROM outbox_events WHERE published_at IS NULL GROUP BY topic;
   ```
2. Verify Redpanda health: `docker compose exec redpanda rpk cluster health`.
3. After fixing the root cause of a DLQ poison message:
   ```bash
   KAFKA_BROKERS=localhost:19092 node scripts/replay-events.mjs --mode=dlq-replay --topic=inventory.events.dlq --limit=100
   ```
4. To rebuild the Catalog read model cleanly from event history:
   ```bash
   CATALOG_DATABASE_URL=... KAFKA_BROKERS=localhost:19092 node scripts/replay-events.mjs --mode=catalog-rebuild
   ```

## 5. P2 — `GatewayRedisFallbackActive`
- Catalog continues serving `200 OK` from `catalog_db`; Gateway keeps local rate/admission limits active.
- Check Redis container/cluster health (`redis-cli ping`) and memory eviction stats.
- Watch PostgreSQL CPU until Redis recovers and cache warms.
