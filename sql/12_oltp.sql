CREATE SCHEMA IF NOT EXISTS oltp;

CREATE TABLE IF NOT EXISTS oltp.customer (
    customer_id text PRIMARY KEY,
    segment     text NOT NULL,
    region      text NOT NULL
);

CREATE TABLE IF NOT EXISTS oltp.customer_segment_history (
    customer_id  text NOT NULL REFERENCES oltp.customer (customer_id),
    segment      text NOT NULL,
    effective_ts timestamptz NOT NULL,
    source       text NOT NULL CHECK (source IN ('INITIAL', 'CHANGE')),
    PRIMARY KEY (customer_id, effective_ts)
);

CREATE TABLE IF NOT EXISTS oltp.product (
    product_id   text PRIMARY KEY,
    category     text NOT NULL,
    product_name text NOT NULL
);

CREATE TABLE IF NOT EXISTS oltp.store (
    store_id text PRIMARY KEY,
    channel  text NOT NULL CHECK (channel IN ('POS', 'ONLINE')),
    region   text NOT NULL
);

CREATE TABLE IF NOT EXISTS oltp.sales_order (
    order_id    text PRIMARY KEY,
    order_ts    timestamptz NOT NULL,
    customer_id text NOT NULL REFERENCES oltp.customer (customer_id),
    store_id    text NOT NULL REFERENCES oltp.store (store_id),
    batch_id    smallint NOT NULL
);

CREATE TABLE IF NOT EXISTS oltp.order_line (
    line_id             text PRIMARY KEY,
    order_id            text NOT NULL REFERENCES oltp.sales_order (order_id),
    product_id          text NOT NULL REFERENCES oltp.product (product_id),
    quantity            int NOT NULL CHECK (quantity > 0),
    unit_price_minor    bigint NOT NULL CHECK (unit_price_minor >= 0),
    unit_discount_minor bigint NOT NULL CHECK (unit_discount_minor >= 0 AND unit_discount_minor <= unit_price_minor),
    unit_cost_minor     bigint NOT NULL CHECK (unit_cost_minor >= 0),
    batch_id            smallint NOT NULL
);

CREATE TABLE IF NOT EXISTS oltp.return_item (
    return_id text PRIMARY KEY,
    line_id   text NOT NULL REFERENCES oltp.order_line (line_id),
    return_ts timestamptz NOT NULL,
    quantity  int NOT NULL CHECK (quantity > 0),
    batch_id  smallint NOT NULL
);

-- Required OLTP indexes
CREATE INDEX IF NOT EXISTS idx_oltp_order_line_order_id    ON oltp.order_line (order_id);
CREATE INDEX IF NOT EXISTS idx_oltp_order_line_product_id  ON oltp.order_line (product_id);
CREATE INDEX IF NOT EXISTS idx_oltp_sales_order_customer_id ON oltp.sales_order (customer_id);
CREATE INDEX IF NOT EXISTS idx_oltp_sales_order_order_ts   ON oltp.sales_order (order_ts);
CREATE INDEX IF NOT EXISTS idx_oltp_sales_order_store_id   ON oltp.sales_order (store_id);
CREATE INDEX IF NOT EXISTS idx_oltp_return_item_line_id    ON oltp.return_item (line_id);

