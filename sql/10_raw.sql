CREATE SCHEMA IF NOT EXISTS raw;

CREATE TABLE IF NOT EXISTS raw.pos_sales (
    batch_id            smallint,
    source_file         text,
    row_num             bigint,
    line_id             text,
    order_id            text,
    order_ts            text,
    customer_id         text,
    product_id          text,
    store_id            text,
    quantity            text,
    unit_price_minor    text,
    unit_discount_minor text,
    unit_cost_minor     text,
    loaded_at           timestamptz NOT NULL DEFAULT now(),
    PRIMARY KEY (source_file, row_num)
);

CREATE TABLE IF NOT EXISTS raw.online_sales (
    batch_id    smallint,
    source_file text,
    row_num     bigint,
    raw_line    text,
    loaded_at   timestamptz NOT NULL DEFAULT now(),
    PRIMARY KEY (source_file, row_num)
);

CREATE TABLE IF NOT EXISTS raw.returns (
    batch_id    smallint,
    source_file text,
    row_num     bigint,
    return_id   text,
    line_id     text,
    return_ts   text,
    quantity    text,
    loaded_at   timestamptz NOT NULL DEFAULT now(),
    PRIMARY KEY (source_file, row_num)
);

CREATE TABLE IF NOT EXISTS raw.customers (
    source_file text,
    row_num     bigint,
    customer_id text,
    segment     text,
    region      text,
    loaded_at   timestamptz NOT NULL DEFAULT now(),
    PRIMARY KEY (source_file, row_num)
);

CREATE TABLE IF NOT EXISTS raw.products (
    source_file  text,
    row_num      bigint,
    product_id   text,
    category     text,
    product_name text,
    loaded_at    timestamptz NOT NULL DEFAULT now(),
    PRIMARY KEY (source_file, row_num)
);

CREATE TABLE IF NOT EXISTS raw.stores (
    source_file text,
    row_num     bigint,
    store_id    text,
    channel     text,
    region      text,
    loaded_at   timestamptz NOT NULL DEFAULT now(),
    PRIMARY KEY (source_file, row_num)
);

CREATE TABLE IF NOT EXISTS raw.customer_changes (
    source_file  text,
    row_num      bigint,
    customer_id  text,
    segment      text,
    effective_ts text,
    loaded_at    timestamptz NOT NULL DEFAULT now(),
    PRIMARY KEY (source_file, row_num)
);

-- Enforce raw layer immutability: forbid any UPDATE statement
CREATE OR REPLACE FUNCTION raw.forbid_update()
RETURNS trigger
LANGUAGE plpgsql
AS $$
BEGIN
    RAISE EXCEPTION 'UPDATE is forbidden on immutable table %.%', TG_TABLE_SCHEMA, TG_TABLE_NAME;
END;
$$;

DO $$
DECLARE
    tbl text;
BEGIN
    FOREACH tbl IN ARRAY ARRAY[
        'pos_sales', 'online_sales', 'returns',
        'customers', 'products', 'stores', 'customer_changes'
    ]
    LOOP
        EXECUTE format('DROP TRIGGER IF EXISTS trg_forbid_update ON raw.%I;', tbl);
        EXECUTE format(
            'CREATE TRIGGER trg_forbid_update BEFORE UPDATE ON raw.%I FOR EACH STATEMENT EXECUTE FUNCTION raw.forbid_update();',
            tbl
        );
    END LOOP;
END;
$$;

