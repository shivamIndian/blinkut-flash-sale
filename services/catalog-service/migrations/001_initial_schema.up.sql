-- catalog_db: Migration 001 (UP)
-- CQRS read model updated strictly from inventory.events (never queries inventory_db).

BEGIN;

CREATE TABLE catalog_stores (
    store_id    TEXT        PRIMARY KEY,
    store_name  TEXT        NOT NULL,
    is_active   BOOLEAN     NOT NULL DEFAULT true,
    created_at  TIMESTAMPTZ NOT NULL DEFAULT now(),
    updated_at  TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE TABLE catalog_products (
    store_id          TEXT        NOT NULL REFERENCES catalog_stores (store_id) ON DELETE CASCADE,
    product_id        TEXT        NOT NULL,
    product_name      TEXT        NOT NULL,
    description       TEXT        NOT NULL DEFAULT '',
    price_paise       INTEGER     NOT NULL CHECK (price_paise >= 0),
    currency          CHAR(3)     NOT NULL DEFAULT 'INR',
    total_qty         INTEGER     NOT NULL CHECK (total_qty >= 0),
    available_qty     INTEGER     NOT NULL CHECK (available_qty >= 0),
    reserved_qty      INTEGER     NOT NULL CHECK (reserved_qty >= 0),
    confirmed_qty     INTEGER     NOT NULL CHECK (confirmed_qty >= 0),
    is_sold_out       BOOLEAN     GENERATED ALWAYS AS (available_qty = 0) STORED,
    is_flash_sale     BOOLEAN     NOT NULL DEFAULT true,
    aggregate_version BIGINT      NOT NULL CHECK (aggregate_version >= 1),
    last_event_id     UUID        NULL,
    last_event_at     TIMESTAMPTZ NOT NULL DEFAULT now(),
    updated_at        TIMESTAMPTZ NOT NULL DEFAULT now(),
    PRIMARY KEY (store_id, product_id),
    CONSTRAINT chk_catalog_conservation
        CHECK (available_qty + reserved_qty + confirmed_qty = total_qty)
);

CREATE INDEX idx_catalog_products_store_flash
    ON catalog_products (store_id, is_flash_sale, product_id);

CREATE INDEX idx_catalog_products_event_lag
    ON catalog_products (last_event_at ASC);

-- Idempotent consumer inbox (inserted inside the same DB tx as projection upsert).
CREATE TABLE processed_events (
    event_id       UUID        PRIMARY KEY,
    consumer_group TEXT        NOT NULL,
    topic          TEXT        NOT NULL,
    partition_id   INTEGER     NOT NULL CHECK (partition_id >= 0),
    msg_offset     BIGINT      NOT NULL CHECK (msg_offset >= 0),
    processed_at   TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE INDEX idx_cat_processed_retention
    ON processed_events (processed_at ASC);

-- Tracks latest applied broker offset per partition for rebuilds and lag observability.
CREATE TABLE projection_checkpoints (
    consumer_group TEXT        NOT NULL,
    topic          TEXT        NOT NULL,
    partition_id   INTEGER     NOT NULL CHECK (partition_id >= 0),
    last_offset    BIGINT      NOT NULL CHECK (last_offset >= 0),
    last_event_at  TIMESTAMPTZ NULL,
    updated_at     TIMESTAMPTZ NOT NULL DEFAULT now(),
    PRIMARY KEY (consumer_group, topic, partition_id)
);

CREATE TABLE schema_migrations (
    version    TEXT        PRIMARY KEY,
    applied_at TIMESTAMPTZ NOT NULL DEFAULT now()
);

INSERT INTO schema_migrations (version) VALUES ('001_initial_schema');

COMMIT;
