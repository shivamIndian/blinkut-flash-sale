-- inventory_db: Migration 001 (UP)
-- Authoritative inventory ledger, TTL reservations, append-only audit log, and transactional outbox.

BEGIN;

CREATE TABLE inventory_items (
    store_id        TEXT        NOT NULL,
    product_id      TEXT        NOT NULL,
    product_name    TEXT        NOT NULL,
    description     TEXT        NOT NULL DEFAULT '',
    price_paise     INTEGER     NOT NULL CHECK (price_paise >= 0),
    currency        CHAR(3)     NOT NULL DEFAULT 'INR',
    total_qty       INTEGER     NOT NULL CHECK (total_qty >= 0),
    available_qty   INTEGER     NOT NULL CHECK (available_qty >= 0),
    reserved_qty    INTEGER     NOT NULL CHECK (reserved_qty >= 0),
    confirmed_qty   INTEGER     NOT NULL CHECK (confirmed_qty >= 0),
    is_flash_sale   BOOLEAN     NOT NULL DEFAULT true,
    version         BIGINT      NOT NULL DEFAULT 1 CHECK (version >= 1),
    reset_epoch     INTEGER     NOT NULL DEFAULT 1 CHECK (reset_epoch >= 1),
    created_at      TIMESTAMPTZ NOT NULL DEFAULT now(),
    updated_at      TIMESTAMPTZ NOT NULL DEFAULT now(),
    PRIMARY KEY (store_id, product_id),
    CONSTRAINT chk_inventory_conservation
        CHECK (available_qty + reserved_qty + confirmed_qty = total_qty),
    CONSTRAINT chk_inventory_available_lte_total
        CHECK (available_qty <= total_qty)
);

CREATE TABLE reservations (
    id                UUID        PRIMARY KEY,
    store_id          TEXT        NOT NULL,
    product_id        TEXT        NOT NULL,
    user_id           TEXT        NOT NULL,
    qty               INTEGER     NOT NULL CHECK (qty > 0),
    status            TEXT        NOT NULL CHECK (status IN ('ACTIVE', 'CONFIRMED', 'RELEASED', 'EXPIRED')),
    expires_at        TIMESTAMPTZ NOT NULL,
    order_id          UUID        NULL,
    transition_reason TEXT        NULL,
    version           BIGINT      NOT NULL DEFAULT 1 CHECK (version >= 1),
    reset_epoch       INTEGER     NOT NULL DEFAULT 1 CHECK (reset_epoch >= 1),
    created_at        TIMESTAMPTZ NOT NULL DEFAULT now(),
    transitioned_at   TIMESTAMPTZ NULL,
    updated_at        TIMESTAMPTZ NOT NULL DEFAULT now(),
    CONSTRAINT fk_reservations_item
        FOREIGN KEY (store_id, product_id)
        REFERENCES inventory_items (store_id, product_id)
        ON DELETE RESTRICT,
    CONSTRAINT chk_reservation_transitioned_at
        CHECK (
            (status = 'ACTIVE' AND transitioned_at IS NULL)
            OR (status <> 'ACTIVE' AND transitioned_at IS NOT NULL)
        )
);

-- Exact-once expiry sweeper index (scans only active reservations ordered by deadline).
CREATE INDEX idx_reservations_active_expiry
    ON reservations (expires_at ASC)
    WHERE status = 'ACTIVE';

-- Prevents the same order from confirming more than one reservation.
CREATE UNIQUE INDEX uq_reservations_confirmed_order_id
    ON reservations (order_id)
    WHERE order_id IS NOT NULL AND status = 'CONFIRMED';

CREATE INDEX idx_reservations_store_product_status
    ON reservations (store_id, product_id, status);

CREATE INDEX idx_reservations_user_created
    ON reservations (user_id, created_at DESC);

-- Append-only mutation audit log proving stock conservation over time.
CREATE TABLE inventory_ledger (
    id                  BIGSERIAL   PRIMARY KEY,
    store_id            TEXT        NOT NULL,
    product_id          TEXT        NOT NULL,
    reservation_id      UUID        NULL REFERENCES reservations (id) ON DELETE SET NULL,
    operation           TEXT        NOT NULL CHECK (operation IN ('SEED', 'RESET', 'RESERVE', 'CONFIRM', 'RELEASE', 'EXPIRE', 'ADJUST')),
    delta_available     INTEGER     NOT NULL,
    delta_reserved      INTEGER     NOT NULL,
    delta_confirmed     INTEGER     NOT NULL,
    resulting_available INTEGER     NOT NULL CHECK (resulting_available >= 0),
    resulting_reserved  INTEGER     NOT NULL CHECK (resulting_reserved >= 0),
    resulting_confirmed INTEGER     NOT NULL CHECK (resulting_confirmed >= 0),
    aggregate_version   BIGINT      NOT NULL CHECK (aggregate_version >= 1),
    correlation_id      TEXT        NOT NULL,
    created_at          TIMESTAMPTZ NOT NULL DEFAULT now(),
    CONSTRAINT fk_ledger_item
        FOREIGN KEY (store_id, product_id)
        REFERENCES inventory_items (store_id, product_id)
        ON DELETE RESTRICT,
    CONSTRAINT chk_ledger_zero_sum_except_seed
        CHECK (
            operation IN ('SEED', 'RESET', 'ADJUST')
            OR (delta_available + delta_reserved + delta_confirmed = 0)
        )
);

CREATE INDEX idx_inventory_ledger_item_version
    ON inventory_ledger (store_id, product_id, aggregate_version DESC);

-- Transactional Outbox (committed inside the exact same tx as stock & reservation mutations).
CREATE TABLE outbox_events (
    seq               BIGSERIAL   PRIMARY KEY,
    event_id          UUID        NOT NULL UNIQUE,
    topic             TEXT        NOT NULL,
    partition_key     TEXT        NOT NULL,
    aggregate_type    TEXT        NOT NULL,
    aggregate_id      TEXT        NOT NULL,
    aggregate_version BIGINT      NOT NULL CHECK (aggregate_version >= 1),
    event_type        TEXT        NOT NULL,
    event_version     INTEGER     NOT NULL DEFAULT 1 CHECK (event_version >= 1),
    producer          TEXT        NOT NULL DEFAULT 'inventory-service',
    correlation_id    TEXT        NOT NULL,
    trace_id          TEXT        NULL,
    payload           JSONB       NOT NULL,
    occurred_at       TIMESTAMPTZ NOT NULL DEFAULT now(),
    published_at      TIMESTAMPTZ NULL,
    attempts          INTEGER     NOT NULL DEFAULT 0 CHECK (attempts >= 0),
    next_attempt_at   TIMESTAMPTZ NOT NULL DEFAULT now(),
    last_error        TEXT        NULL,
    CONSTRAINT uq_inv_outbox_aggregate_version
        UNIQUE (aggregate_type, aggregate_id, aggregate_version)
);

CREATE INDEX idx_inv_outbox_unpublished
    ON outbox_events (aggregate_id, seq ASC)
    WHERE published_at IS NULL;

CREATE INDEX idx_inv_outbox_retention
    ON outbox_events (published_at ASC)
    WHERE published_at IS NOT NULL;

-- Track migration history inside the owned database.
CREATE TABLE schema_migrations (
    version    TEXT        PRIMARY KEY,
    applied_at TIMESTAMPTZ NOT NULL DEFAULT now()
);

INSERT INTO schema_migrations (version) VALUES ('001_initial_schema');

COMMIT;
