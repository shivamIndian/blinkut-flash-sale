-- inventory_db: Migration 002 (UP)
-- Adds reservation request idempotency table and consumer inbox table for duplicate event tests.

BEGIN;

CREATE TABLE reservation_idempotency (
    user_id         TEXT        NOT NULL,
    idempotency_key TEXT        NOT NULL,
    request_hash    CHAR(64)    NOT NULL,
    reservation_id  UUID        NOT NULL REFERENCES reservations (id) ON DELETE CASCADE,
    expires_at      TIMESTAMPTZ NOT NULL,
    created_at      TIMESTAMPTZ NOT NULL DEFAULT now(),
    PRIMARY KEY (user_id, idempotency_key)
);

CREATE INDEX idx_res_idempotency_expires
    ON reservation_idempotency (expires_at ASC);

CREATE TABLE processed_events (
    event_id       UUID        PRIMARY KEY,
    consumer_group TEXT        NOT NULL,
    topic          TEXT        NOT NULL,
    partition_id   INTEGER     NOT NULL CHECK (partition_id >= 0),
    msg_offset     BIGINT      NOT NULL CHECK (msg_offset >= 0),
    processed_at   TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE INDEX idx_inv_processed_retention
    ON processed_events (processed_at ASC);

INSERT INTO schema_migrations (version) VALUES ('002_reservation_idempotency');

COMMIT;
