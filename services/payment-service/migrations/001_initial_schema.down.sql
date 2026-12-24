-- payment_db: Migration 001 (DOWN)
BEGIN;

DROP TABLE IF EXISTS outbox_events;
DROP TABLE IF EXISTS outbound_webhook_jobs;
DROP TABLE IF EXISTS webhook_deliveries;
DROP TABLE IF EXISTS payment_refunds;
DROP TABLE IF EXISTS payments;
DELETE FROM schema_migrations WHERE version = '001_initial_schema';
DROP TABLE IF EXISTS schema_migrations;

COMMIT;
