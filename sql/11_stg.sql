CREATE SCHEMA IF NOT EXISTS stg;

-- Safe-casting helpers for raw text ingestion
CREATE OR REPLACE FUNCTION stg.try_int(val text)
RETURNS int
LANGUAGE plpgsql
IMMUTABLE
STRICT
AS $$
BEGIN
    IF BTRIM(val) !~ '^[+-]?[0-9]+$' THEN
        RETURN NULL;
    END IF;
    RETURN BTRIM(val)::int;
EXCEPTION WHEN OTHERS THEN
    RETURN NULL;
END;
$$;

CREATE OR REPLACE FUNCTION stg.try_bigint(val text)
RETURNS bigint
LANGUAGE plpgsql
IMMUTABLE
STRICT
AS $$
BEGIN
    IF BTRIM(val) !~ '^[+-]?[0-9]+$' THEN
        RETURN NULL;
    END IF;
    RETURN BTRIM(val)::bigint;
EXCEPTION WHEN OTHERS THEN
    RETURN NULL;
END;
$$;

CREATE OR REPLACE FUNCTION stg.try_timestamptz(val text)
RETURNS timestamptz
LANGUAGE plpgsql
IMMUTABLE
STRICT
AS $$
BEGIN
    -- Allows ISO-8601 timestamps with or without explicit timezone offsets
    IF BTRIM(val) !~ '^\d{4}-\d{2}-\d{2}[T ]\d{2}:\d{2}:\d{2}(\.\d+)?(Z|[+-]\d{2}:?\d{2})?$' THEN
        RETURN NULL;
    END IF;
    RETURN BTRIM(val)::timestamptz;
EXCEPTION WHEN OTHERS THEN
    RETURN NULL;
END;
$$;

-- Staging tables
CREATE TABLE IF NOT EXISTS stg.sales_line (
    batch_id            smallint    NOT NULL,
    channel             text,
    source_file         text        NOT NULL,
    row_num             bigint      NOT NULL,
    line_id             text,
    order_id            text,
    order_ts            timestamptz,
    customer_id         text,
    product_id          text,
    store_id            text,
    quantity            int,
    unit_price_minor    bigint,
    unit_discount_minor bigint,
    unit_cost_minor     bigint,
    status              text        NOT NULL CHECK (status IN ('VALID', 'DUPLICATE', 'REJECTED')),
    reject_reason       text,
    validated_at        timestamptz NOT NULL DEFAULT now(),
    PRIMARY KEY (source_file, row_num)
);

CREATE TABLE IF NOT EXISTS stg.return_item (
    batch_id      smallint    NOT NULL,
    source_file   text        NOT NULL,
    row_num       bigint      NOT NULL,
    return_id     text,
    line_id       text,
    return_ts     timestamptz,
    quantity      int,
    status        text        NOT NULL CHECK (status IN ('VALID', 'DUPLICATE', 'REJECTED')),
    reject_reason text,
    validated_at  timestamptz NOT NULL DEFAULT now(),
    PRIMARY KEY (source_file, row_num)
);

-- Indexes for batch processing and validation queries
CREATE INDEX IF NOT EXISTS idx_stg_sales_line_batch_status
    ON stg.sales_line (batch_id, status);

CREATE INDEX IF NOT EXISTS idx_stg_return_item_batch_status
    ON stg.return_item (batch_id, status);
