-- inventory_db: Migration 001 (DOWN)
BEGIN;

DROP TABLE IF EXISTS outbox_events;
DROP TABLE IF EXISTS inventory_ledger;
DROP TABLE IF EXISTS reservations;
DROP TABLE IF EXISTS inventory_items;
DELETE FROM schema_migrations WHERE version = '001_initial_schema';
DROP TABLE IF EXISTS schema_migrations;

COMMIT;
