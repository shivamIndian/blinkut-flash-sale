-- inventory_db: Migration 002 (DOWN)
BEGIN;

DROP TABLE IF EXISTS processed_events;
DROP TABLE IF EXISTS reservation_idempotency;
DELETE FROM schema_migrations WHERE version = '002_reservation_idempotency';

COMMIT;
