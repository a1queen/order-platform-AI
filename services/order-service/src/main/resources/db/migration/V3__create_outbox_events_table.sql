-- Outbox table for reliable asynchronous domain event publishing.
-- pk_outbox_events already indexes id, so no separate single-column index on id is created.
CREATE TABLE outbox_events (
    id               UUID          NOT NULL,
    aggregate_type   VARCHAR(64)   NOT NULL,
    aggregate_id     UUID          NOT NULL,
    event_type       VARCHAR(128)  NOT NULL,
    schema_version   INTEGER       NOT NULL,
    payload          JSONB         NOT NULL,
    status           VARCHAR(16)   NOT NULL,
    retry_count      INTEGER       NOT NULL DEFAULT 0,
    next_attempt_at  TIMESTAMPTZ   NOT NULL,
    created_at       TIMESTAMPTZ   NOT NULL,
    published_at     TIMESTAMPTZ,
    last_error       VARCHAR(1024),
    CONSTRAINT pk_outbox_events PRIMARY KEY (id),
    CONSTRAINT ck_outbox_events_aggregate_type_not_blank CHECK (length(btrim(aggregate_type)) > 0),
    CONSTRAINT ck_outbox_events_event_type_not_blank CHECK (length(btrim(event_type)) > 0),
    CONSTRAINT ck_outbox_events_schema_version CHECK (schema_version >= 1),
    CONSTRAINT ck_outbox_events_status CHECK (status IN ('PENDING', 'PUBLISHED', 'FAILED')),
    CONSTRAINT ck_outbox_events_retry_count CHECK (retry_count >= 0)
);

-- Partial index covering only active PENDING rows ordered by the polling query columns.
CREATE INDEX idx_outbox_events_pending_poll
    ON outbox_events (next_attempt_at, created_at, id)
    WHERE status = 'PENDING';
