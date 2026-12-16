CREATE INDEX idx_orders_listing_created_at_id
    ON orders (created_at DESC, id DESC);

CREATE INDEX idx_orders_listing_customer_created_at_id
    ON orders (customer_id, created_at DESC, id DESC);

CREATE INDEX idx_orders_listing_status_created_at_id
    ON orders (status, created_at DESC, id DESC);

CREATE INDEX idx_orders_listing_customer_status_created_at_id
    ON orders (customer_id, status, created_at DESC, id DESC);