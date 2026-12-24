-- checkout_db: Migration 001 (UP)
-- Order state machine, Checkout Saga audit log, idempotency keys, outbox, and consumer inbox.

BEGIN;

CREATE TABLE orders (
    id                      UUID        PRIMARY KEY,
    user_id                 TEXT        NOT NULL,
    reservation_id          UUID        NOT NULL UNIQUE,
    store_id                TEXT        NOT NULL,
    product_id              TEXT        NOT NULL,
    qty                     INTEGER     NOT NULL CHECK (qty > 0),
    amount_paise            INTEGER     NOT NULL CHECK (amount_paise >= 0),
    currency                CHAR(3)     NOT NULL DEFAULT 'INR',
    idempotency_key         TEXT        NOT NULL,
    payment_id              UUID        NULL UNIQUE,
    payment_idempotency_key TEXT        NOT NULL UNIQUE,
    status                  TEXT        NOT NULL CHECK (
                                status IN (
                                    'INITIATED',
                                    'PAYMENT_PENDING',
                                    'RECONCILING',
                                    'CONFIRMING_INVENTORY',
                                    'RELEASING_INVENTORY',
                                    'COMPENSATING_REFUND',
                                    'CONFIRMED',
                                    'CANCELLED',
                                    'TIMED_OUT',
                                    'REFUNDED',
                                    'REFUND_FAILED'
                                )
                            ),
    failure_reason          TEXT        NULL,
    payment_timeout_at      TIMESTAMPTZ NULL,
    correlation_id          TEXT        NOT NULL,
    trace_id                TEXT        NULL,
    version                 BIGINT      NOT NULL DEFAULT 1 CHECK (version >= 1),
    created_at              TIMESTAMPTZ NOT NULL DEFAULT now(),
    updated_at              TIMESTAMPTZ NOT NULL DEFAULT now(),
    confirmed_at            TIMESTAMPTZ NULL,
    completed_at            TIMESTAMPTZ NULL,
    CONSTRAINT uq_orders_user_idempotency_key
        UNIQUE (user_id, idempotency_key),
    CONSTRAINT chk_orders_confirmed_timestamp
        CHECK (
            (status = 'CONFIRMED' AND confirmed_at IS NOT NULL)
            OR (status <> 'CONFIRMED')
        ),
    CONSTRAINT chk_orders_completed_timestamp
        CHECK (
            (status IN ('CONFIRMED', 'CANCELLED', 'TIMED_OUT', 'REFUNDED') AND completed_at IS NOT NULL)
            OR (status NOT IN ('CONFIRMED', 'CANCELLED', 'TIMED_OUT', 'REFUNDED'))
        )
);

-- Supports payment timeout reconciliation sweeper.
CREATE INDEX idx_orders_pending_timeout
    ON orders (payment_timeout_at ASC)
    WHERE status = 'PAYMENT_PENDING' AND payment_timeout_at IS NOT NULL;

-- Supports recovery sweeper resuming in-flight sagas after process crash.
CREATE INDEX idx_orders_active_saga
    ON orders (status, updated_at ASC)
    WHERE status IN ('RECONCILING', 'CONFIRMING_INVENTORY', 'RELEASING_INVENTORY', 'COMPENSATING_REFUND');

CREATE INDEX idx_orders_user_created
    ON orders (user_id, created_at DESC);

-- Append-only saga state transition log.
CREATE TABLE order_state_transitions (
    id               BIGSERIAL   PRIMARY KEY,
    order_id         UUID        NOT NULL REFERENCES orders (id) ON DELETE CASCADE,
    from_status      TEXT        NULL,
    to_status        TEXT        NOT NULL,
    reason           TEXT        NOT NULL,
    trigger_event_id UUID        NULL,
    correlation_id   TEXT        NOT NULL,
    created_at       TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE INDEX idx_order_transitions_order_id
    ON order_state_transitions (order_id, id ASC);

-- Request-level idempotency store (payload hash prevents key reuse with mutated bodies).
CREATE TABLE idempotency_keys (
    id              BIGSERIAL   PRIMARY KEY,
    user_id         TEXT        NOT NULL,
    idempotency_key TEXT        NOT NULL,
    endpoint        TEXT        NOT NULL,
    request_hash    CHAR(64)    NOT NULL,
    state           TEXT        NOT NULL CHECK (state IN ('IN_PROGRESS', 'COMPLETED')),
    order_id        UUID        NULL REFERENCES orders (id) ON DELETE SET NULL,
    response_status INTEGER     NULL,
    response_body   JSONB       NULL,
    locked_until    TIMESTAMPTZ NULL,
    expires_at      TIMESTAMPTZ NOT NULL,
    created_at      TIMESTAMPTZ NOT NULL DEFAULT now(),
    updated_at      TIMESTAMPTZ NOT NULL DEFAULT now(),
    CONSTRAINT uq_idempotency_scope
        UNIQUE (user_id, idempotency_key, endpoint),
    CONSTRAINT chk_idempotency_completed_fields
        CHECK (
            (state = 'IN_PROGRESS')
            OR (state = 'COMPLETED' AND response_status IS NOT NULL AND response_body IS NOT NULL)
        )
);

CREATE INDEX idx_idempotency_expires
    ON idempotency_keys (expires_at ASC);

-- Transactional Outbox for order.events.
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
    producer          TEXT        NOT NULL DEFAULT 'checkout-service',
    correlation_id    TEXT        NOT NULL,
    trace_id          TEXT        NULL,
    payload           JSONB       NOT NULL,
    occurred_at       TIMESTAMPTZ NOT NULL DEFAULT now(),
    published_at      TIMESTAMPTZ NULL,
    attempts          INTEGER     NOT NULL DEFAULT 0 CHECK (attempts >= 0),
    next_attempt_at   TIMESTAMPTZ NOT NULL DEFAULT now(),
    last_error        TEXT        NULL,
    CONSTRAINT uq_chk_outbox_aggregate_version
        UNIQUE (aggregate_type, aggregate_id, aggregate_version)
);

CREATE INDEX idx_chk_outbox_unpublished
    ON outbox_events (aggregate_id, seq ASC)
    WHERE published_at IS NULL;

CREATE INDEX idx_chk_outbox_retention
    ON outbox_events (published_at ASC)
    WHERE published_at IS NOT NULL;

-- Idempotent consumer inbox (payment.events, inventory.events).
CREATE TABLE processed_events (
    event_id       UUID        PRIMARY KEY,
    consumer_group TEXT        NOT NULL,
    topic          TEXT        NOT NULL,
    partition_id   INTEGER     NOT NULL CHECK (partition_id >= 0),
    msg_offset     BIGINT      NOT NULL CHECK (msg_offset >= 0),
    processed_at   TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE INDEX idx_chk_processed_retention
    ON processed_events (processed_at ASC);

CREATE TABLE schema_migrations (
    version    TEXT        PRIMARY KEY,
    applied_at TIMESTAMPTZ NOT NULL DEFAULT now()
);

INSERT INTO schema_migrations (version) VALUES ('001_initial_schema');

COMMIT;
