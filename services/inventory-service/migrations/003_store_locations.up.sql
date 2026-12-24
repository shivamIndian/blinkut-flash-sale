-- inventory_db: Migration 003 (UP)
-- Adds dark-store geospatial coordinates for Bonus 1 (nearest-store fulfilment).

BEGIN;

CREATE TABLE store_locations (
    store_id   TEXT             PRIMARY KEY,
    store_name TEXT             NOT NULL,
    latitude   DOUBLE PRECISION NOT NULL CHECK (latitude >= -90 AND latitude <= 90),
    longitude  DOUBLE PRECISION NOT NULL CHECK (longitude >= -180 AND longitude <= 180),
    is_active  BOOLEAN          NOT NULL DEFAULT true,
    updated_at TIMESTAMPTZ      NOT NULL DEFAULT now()
);

CREATE INDEX idx_store_locations_active
    ON store_locations (is_active)
    WHERE is_active = true;

-- Seed 5 sample dark stores (Bengaluru cluster) for immediate nearest-store demos.
INSERT INTO store_locations (store_id, store_name, latitude, longitude) VALUES
    ('store-1', 'Indiranagar Dark Store',   12.9716, 77.6412),
    ('store-2', 'Koramangala Dark Store',   12.9352, 77.6245),
    ('store-3', 'HSR Layout Dark Store',    12.9121, 77.6446),
    ('store-4', 'Whitefield Dark Store',    12.9698, 77.7499),
    ('store-5', 'Jayanagar Dark Store',     12.9250, 77.5938)
ON CONFLICT (store_id) DO NOTHING;

INSERT INTO schema_migrations (version) VALUES ('003_store_locations');

COMMIT;
