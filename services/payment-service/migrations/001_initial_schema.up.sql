-- payment_db: Migration 001 (UP)
-- Payment intents, refunds/voids, inbound webhook idempotency ledger, outbound webhook jobs, and outbox.

BEGIN;

CREATE TABLE payments (
    id                      UUID        PRIMARY KEY,
    order_id                UUID        NOT NULL UNIQUE,
    user_id                 TEXT        NOT NULL,
    amount_paise            INTEGER     NOT NULL CHECK (amount_paise >= 0),
    currency                CHAR(3)     NOT NULL DEFAULT 'INR',
    payment_idempotency_key TEXT        NOT NULL UNIQUE,
    provider_ref            TEXT        NULL UNIQUE,
    status                  TEXT        NOT NULL CHECK (
                                status IN (
                                    'INITIATED',
                                    'PENDING',
                                    'SUCCEEDED',
                                    'FAILED',
                                    'TIMED_OUT',
                                    'VOIDED',
                                    'REFUNDED'
                                )
                            ),
    failure_code            TEXT        NULL,
    failure_message         TEXT        NULL,
    correlation_id          TEXT        NOT NULL,
    trace_id                TEXT        NULL,
    version                 BIGINT      NOT NULL DEFAULT 1 CHECK (version >= 1),
    created_at              TIMESTAMPTZ NOT NULL DEFAULT now(),
    updated_at              TIMESTAMPTZ NOT NULL DEFAULT now(),
    settled_at              TIMESTAMPTZ NULL
);

CREATE INDEX idx_payments_pending
    ON payments (created_at ASC)
    WHERE status IN ('INITIATED', 'PENDING');

-- Records VOID / REFUND compensations safely (at most one per payment + compensation_type).
CREATE TABLE payment_refunds (
    id                     UUID        PRIMARY KEY,
    payment_id             UUID        NOT NULL REFERENCES payments (id) ON DELETE RESTRICT,
    order_id               UUID        NOT NULL,
    compensation_type      TEXT        NOT NULL CHECK (compensation_type IN ('VOID', 'REFUND')),
    refund_idempotency_key TEXT        NOT NULL UNIQUE,
    amount_paise           INTEGER     NOT NULL CHECK (amount_paise >= 0),
    reason                 TEXT        NOT NULL,
    status                 TEXT        NOT NULL CHECK (status IN ('REQUESTED', 'SUCCEEDED', 'FAILED')),
    attempts               INTEGER     NOT NULL DEFAULT 0 CHECK (attempts >= 0),
    last_error             TEXT        NULL,
    created_at             TIMESTAMPTZ NOT NULL DEFAULT now(),
    updated_at             TIMESTAMPTZ NOT NULL DEFAULT now(),
    CONSTRAINT uq_payment_refund_type
        UNIQUE (payment_id, compensation_type)
);

-- Inbound webhook idempotency & forensic audit table (stores verified raw bytes hash).
CREATE TABLE webhook_deliveries (
    id                  BIGSERIAL   PRIMARY KEY,
    provider_event_id   TEXT        NOT NULL UNIQUE,
    payment_id          UUID        NULL REFERENCES payments (id) ON DELETE SET NULL,
    event_type          TEXT        NOT NULL,
    signature_timestamp BIGINT      NOT NULL,
    payload_sha256      CHAR(64)    NOT NULL,
    raw_payload         BYTEA       NOT NULL,
    processing_status   TEXT        NOT NULL CHECK (processing_status IN ('PROCESSED', 'DUPLICATE', 'IGNORED')),
    received_at         TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE INDEX idx_webhook_deliveries_payment
    ON webhook_deliveries (payment_id, received_at DESC);

CREATE INDEX idx_webhook_deliveries_retention
    ON webhook_deliveries (received_at ASC);

-- Outbound signed webhook delivery queue for the mock payment provider.
CREATE TABLE outbound_webhook_jobs (
    id                UUID        PRIMARY KEY,
    payment_id        UUID        NOT NULL REFERENCES payments (id) ON DELETE CASCADE,
    provider_event_id TEXT        NOT NULL UNIQUE,
    event_type        TEXT        NOT NULL,
    payload           JSONB       NOT NULL,
    status            TEXT        NOT NULL CHECK (status IN ('PENDING', 'SENT', 'FAILED', 'DEAD_LETTER')),
    attempts          INTEGER     NOT NULL DEFAULT 0 CHECK (attempts >= 0),
    max_attempts      INTEGER     NOT NULL DEFAULT 5 CHECK (max_attempts >= 1),
    scheduled_at      TIMESTAMPTZ NOT NULL,
    last_status_code  INTEGER     NULL,
    last_error        TEXT        NULL,
    sent_at           TIMESTAMPTZ NULL,
    created_at        TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE INDEX idx_outbound_webhooks_due
    ON outbound_webhook_jobs (scheduled_at ASC)
    WHERE status = 'PENDING';

-- Transactional Outbox for payment.events.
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
    producer          TEXT        NOT NULL DEFAULT 'payment-service',
    correlation_id    TEXT        NOT NULL,
    trace_id          TEXT        NULL,
    payload           JSONB       NOT NULL,
    occurred_at       TIMESTAMPTZ NOT NULL DEFAULT now(),
    published_at      TIMESTAMPTZ NULL,
    attempts          INTEGER     NOT NULL DEFAULT 0 CHECK (attempts >= 0),
    next_attempt_at   TIMESTAMPTZ NOT NULL DEFAULT now(),
    last_error        TEXT        NULL,
    CONSTRAINT uq_pay_outbox_aggregate_version
        UNIQUE (aggregate_type, aggregate_id, aggregate_version)
);

CREATE INDEX idx_pay_outbox_unpublished
    ON outbox_events (aggregate_id, seq ASC)
    WHERE published_at IS NULL;

CREATE INDEX idx_pay_outbox_retention
    ON outbox_events (published_at ASC)
    WHERE published_at IS NOT NULL;

CREATE TABLE schema_migrations (
    version    TEXT        PRIMARY KEY,
    applied_at TIMESTAMPTZ NOT NULL DEFAULT now()
);

INSERT INTO schema_migrations (version) VALUES ('001_initial_schema');

COMMIT;
