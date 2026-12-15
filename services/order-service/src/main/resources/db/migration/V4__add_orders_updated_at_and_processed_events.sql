ALTER TABLE orders
    ADD COLUMN updated_at TIMESTAMPTZ;

UPDATE orders
SET updated_at = created_at;

ALTER TABLE orders
    ALTER COLUMN updated_at SET NOT NULL,
    ADD CONSTRAINT ck_orders_updated_at_not_before_created_at CHECK (updated_at >= created_at),
    ADD CONSTRAINT ck_orders_status_format CHECK (status ~ '^[A-Z][A-Z0-9_]{0,31}$');

CREATE TABLE processed_events (
    event_id      UUID          NOT NULL,
    order_id      UUID          NOT NULL,
    event_type    VARCHAR(128)  NOT NULL,
    processed_at  TIMESTAMPTZ   NOT NULL,
    CONSTRAINT pk_processed_events PRIMARY KEY (event_id),
    CONSTRAINT ck_processed_events_event_type_not_blank CHECK (length(btrim(event_type)) > 0)
);