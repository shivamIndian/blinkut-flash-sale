-- catalog_db: Migration 001 (DOWN)
BEGIN;

DROP TABLE IF EXISTS projection_checkpoints;
DROP TABLE IF EXISTS processed_events;
DROP TABLE IF EXISTS catalog_products;
DROP TABLE IF EXISTS catalog_stores;
DELETE FROM schema_migrations WHERE version = '001_initial_schema';
DROP TABLE IF EXISTS schema_migrations;

COMMIT;
