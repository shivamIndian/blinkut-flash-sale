-- notification_db: Migration 001 (UP)
-- Idempotent notification dispatch records, consumer inbox, and transactional outbox.

BEGIN;

CREATE TABLE notifications (
    id              UUID        PRIMARY KEY,
    source_event_id UUID        NOT NULL,
    order_id        UUID        NOT NULL,
    user_id         TEXT        NOT NULL,
    channel         TEXT        NOT NULL CHECK (channel IN ('EMAIL', 'SMS', 'PUSH', 'WEBHOOK_SINK')),
    template_type   TEXT        NOT NULL CHECK (
                        template_type IN (
                            'ORDER_CONFIRMED',
                            'ORDER_CANCELLED',
                            'ORDER_TIMED_OUT',
                            'PAYMENT_REFUNDED'
                        )
                    ),
    status          TEXT        NOT NULL CHECK (status IN ('PENDING', 'SENT', 'FAILED')),
    payload         JSONB       NOT NULL,
    attempts        INTEGER     NOT NULL DEFAULT 0 CHECK (attempts >= 0),
    last_error      TEXT        NULL,
    correlation_id  TEXT        NOT NULL,
    trace_id        TEXT        NULL,
    version         BIGINT      NOT NULL DEFAULT 1 CHECK (version >= 1),
    created_at      TIMESTAMPTZ NOT NULL DEFAULT now(),
    sent_at         TIMESTAMPTZ NULL,
    CONSTRAINT uq_notifications_order_template_channel
        UNIQUE (order_id, template_type, channel),
    CONSTRAINT uq_notifications_source_event_channel
        UNIQUE (source_event_id, channel)
);

CREATE INDEX idx_notifications_user_created
    ON notifications (user_id, created_at DESC);

CREATE INDEX idx_notifications_pending
    ON notifications (created_at ASC)
    WHERE status = 'PENDING';

-- Idempotent consumer inbox (order.events, payment.events).
CREATE TABLE processed_events (
    event_id       UUID        PRIMARY KEY,
    consumer_group TEXT        NOT NULL,
    topic          TEXT        NOT NULL,
    partition_id   INTEGER     NOT NULL CHECK (partition_id >= 0),
    msg_offset     BIGINT      NOT NULL CHECK (msg_offset >= 0),
    processed_at   TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE INDEX idx_notif_processed_retention
    ON processed_events (processed_at ASC);

-- Transactional outbox for notification.dispatched events.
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
    producer          TEXT        NOT NULL DEFAULT 'notification-worker',
    correlation_id    TEXT        NOT NULL,
    trace_id          TEXT        NULL,
    payload           JSONB       NOT NULL,
    occurred_at       TIMESTAMPTZ NOT NULL DEFAULT now(),
    published_at      TIMESTAMPTZ NULL,
    attempts          INTEGER     NOT NULL DEFAULT 0 CHECK (attempts >= 0),
    next_attempt_at   TIMESTAMPTZ NOT NULL DEFAULT now(),
    last_error        TEXT        NULL,
    CONSTRAINT uq_notif_outbox_aggregate_version
        UNIQUE (aggregate_type, aggregate_id, aggregate_version)
);

CREATE INDEX idx_notif_outbox_unpublished
    ON outbox_events (aggregate_id, seq ASC)
    WHERE published_at IS NULL;

CREATE INDEX idx_notif_outbox_retention
    ON outbox_events (published_at ASC)
    WHERE published_at IS NOT NULL;

CREATE TABLE schema_migrations (
    version    TEXT        PRIMARY KEY,
    applied_at TIMESTAMPTZ NOT NULL DEFAULT now()
);

INSERT INTO schema_migrations (version) VALUES ('001_initial_schema');

COMMIT;
