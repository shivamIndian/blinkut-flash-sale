-- checkout_db: Migration 001 (DOWN)
BEGIN;

DROP TABLE IF EXISTS processed_events;
DROP TABLE IF EXISTS outbox_events;
DROP TABLE IF EXISTS idempotency_keys;
DROP TABLE IF EXISTS order_state_transitions;
DROP TABLE IF EXISTS orders;
DELETE FROM schema_migrations WHERE version = '001_initial_schema';
DROP TABLE IF EXISTS schema_migrations;

COMMIT;
