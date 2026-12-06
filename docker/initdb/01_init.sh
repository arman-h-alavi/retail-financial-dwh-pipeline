#!/bin/bash
set -Eeuo pipefail
psql -v ON_ERROR_STOP=1 -U "$POSTGRES_USER" -d postgres <<SQL
CREATE ROLE retail_etl LOGIN PASSWORD '${RETAIL_ETL_PASSWORD}' CREATEDB;
CREATE ROLE retail_ro  LOGIN PASSWORD '${RETAIL_RO_PASSWORD}';
SQL
for db in retail_dev retail_standard retail_fixture retail_lab airflow; do
  psql -v ON_ERROR_STOP=1 -U "$POSTGRES_USER" -d postgres -c "CREATE DATABASE $db OWNER retail_etl;"
done
for db in retail_dev retail_standard retail_fixture; do
  PGPASSWORD="$RETAIL_ETL_PASSWORD" psql -v ON_ERROR_STOP=1 -h localhost -U retail_etl -d "$db" -f /sql/00_common.sql
  psql -v ON_ERROR_STOP=1 -U "$POSTGRES_USER" -d "$db" <<SQL
GRANT CONNECT ON DATABASE $db TO retail_ro;
GRANT USAGE ON SCHEMA raw,stg,oltp,dwh,mart,ops TO retail_ro;
ALTER DEFAULT PRIVILEGES FOR ROLE retail_etl IN SCHEMA raw,stg,oltp,dwh,mart,ops GRANT SELECT ON TABLES TO retail_ro;
GRANT SELECT ON ALL TABLES IN SCHEMA raw,stg,oltp,dwh,mart,ops TO retail_ro;
SQL
done
