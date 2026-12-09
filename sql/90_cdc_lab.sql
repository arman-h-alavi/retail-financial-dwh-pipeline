\set ON_ERROR_STOP on

DO $$
BEGIN
    IF current_database() <> 'retail_lab' THEN
        RAISE EXCEPTION 'Run the CDC lab in retail_lab';
    END IF;
END;
$$;

CREATE SCHEMA IF NOT EXISTS cdc_lab;
CREATE TABLE IF NOT EXISTS cdc_lab.customer_contact (
    id bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    customer_id text NOT NULL,
    email text NOT NULL,
    updated_at timestamptz NOT NULL DEFAULT clock_timestamp()
);
ALTER TABLE cdc_lab.customer_contact REPLICA IDENTITY FULL;
