CREATE TABLE orders (
    id               UUID           NOT NULL,
    customer_id      UUID           NOT NULL,
    currency         VARCHAR(3)     NOT NULL,
    status           VARCHAR(32)    NOT NULL,
    total_amount     NUMERIC(19, 4) NOT NULL,
    idempotency_key  VARCHAR(128)   NOT NULL,
    request_hash     VARCHAR(64)    NOT NULL,
    created_at       TIMESTAMPTZ    NOT NULL,
    CONSTRAINT pk_orders PRIMARY KEY (id),
    CONSTRAINT uk_orders_idempotency_key UNIQUE (idempotency_key),
    CONSTRAINT ck_orders_currency CHECK (currency ~ '^[A-Z]{3}$'),
    CONSTRAINT ck_orders_total_amount_positive CHECK (total_amount > 0),
    CONSTRAINT ck_orders_idempotency_key_not_blank CHECK (length(btrim(idempotency_key)) > 0),
    CONSTRAINT ck_orders_request_hash_format CHECK (request_hash ~ '^[0-9a-f]{64}$')
);

-- pk_order_items (order_id, line_number) already indexes order_id as its leading column, so no separate index on order_id is needed.
CREATE TABLE order_items (
    order_id     UUID           NOT NULL,
    line_number  INTEGER        NOT NULL,
    product_id   UUID           NOT NULL,
    quantity     INTEGER        NOT NULL,
    unit_price   NUMERIC(19, 4) NOT NULL,
    CONSTRAINT pk_order_items PRIMARY KEY (order_id, line_number),
    CONSTRAINT fk_order_items_order FOREIGN KEY (order_id) REFERENCES orders (id),
    CONSTRAINT uk_order_items_order_product UNIQUE (order_id, product_id),
    CONSTRAINT ck_order_items_line_number CHECK (line_number >= 0),
    CONSTRAINT ck_order_items_quantity_positive CHECK (quantity > 0),
    CONSTRAINT ck_order_items_unit_price_positive CHECK (unit_price > 0)
);
