-- Payments settled for consumed order.created events (1:1 per order_id).
-- Note: pk_payments (id) and uk_payments_order_id (order_id) already create unique B-tree indexes,
-- so no separate single-column indexes on id or order_id are added.
CREATE TABLE payments (
    id                 UUID           NOT NULL,
    order_id           UUID           NOT NULL,
    amount             NUMERIC(19, 4) NOT NULL,
    currency           VARCHAR(3)     NOT NULL,
    provider           VARCHAR(32)    NOT NULL,
    provider_reference VARCHAR(128),
    status             VARCHAR(32)    NOT NULL,
    failure_reason     VARCHAR(512),
    created_at         TIMESTAMPTZ    NOT NULL,
    updated_at         TIMESTAMPTZ    NOT NULL,
    CONSTRAINT pk_payments PRIMARY KEY (id),
    CONSTRAINT uk_payments_order_id UNIQUE (order_id),
    CONSTRAINT ck_payments_amount_positive CHECK (amount > 0),
    CONSTRAINT ck_payments_currency_format CHECK (currency ~ '^[A-Z]{3}$'),
    CONSTRAINT ck_payments_provider_format CHECK (provider ~ '^[A-Z][A-Z0-9_]{0,31}$'),
    CONSTRAINT ck_payments_status_format CHECK (status ~ '^[A-Z][A-Z0-9_]{0,31}$'),
    CONSTRAINT ck_payments_provider_reference_not_blank CHECK (
        provider_reference IS NULL OR length(btrim(provider_reference)) > 0
    ),
    CONSTRAINT ck_payments_failure_reason_not_blank CHECK (
        failure_reason IS NULL OR length(btrim(failure_reason)) > 0
    ),
    CONSTRAINT ck_payments_succeeded_fields CHECK (
        status <> 'SUCCEEDED' OR (provider_reference IS NOT NULL AND failure_reason IS NULL)
    ),
    CONSTRAINT ck_payments_failed_fields CHECK (
        status <> 'FAILED' OR failure_reason IS NOT NULL
    ),
    CONSTRAINT ck_payments_updated_at_not_before_created_at CHECK (updated_at >= created_at)
);

-- Deduplication log of processed inbound Kafka event IDs.
-- Note: order_id is intentionally non-unique so duplicate order events carrying a distinct event_id
-- can be recorded as processed and skipped without creating a second payments row.
CREATE TABLE processed_events (
    event_id     UUID         NOT NULL,
    order_id     UUID         NOT NULL,
    event_type   VARCHAR(128) NOT NULL,
    processed_at TIMESTAMPTZ  NOT NULL,
    CONSTRAINT pk_processed_events PRIMARY KEY (event_id),
    CONSTRAINT ck_processed_events_event_type_not_blank CHECK (length(btrim(event_type)) > 0)
);
