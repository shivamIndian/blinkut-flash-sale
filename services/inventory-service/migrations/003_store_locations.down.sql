-- inventory_db: Migration 003 (DOWN)
BEGIN;

DROP TABLE IF EXISTS store_locations;
DELETE FROM schema_migrations WHERE version = '003_store_locations';

COMMIT;
