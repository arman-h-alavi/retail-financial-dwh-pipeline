#!/bin/bash
# Runs once, on first start of an empty data volume (as superuser, via unix socket).
set -Eeuo pipefail
SQL_DIR="${SQL_DIR:-/sql}"
PSQL=(psql -v ON_ERROR_STOP=1 -U "$POSTGRES_USER")

"${PSQL[@]}" -d postgres <<SQL
CREATE ROLE retail_etl LOGIN PASSWORD '${ETL_PASSWORD}' CREATEDB REPLICATION;
CREATE ROLE retail_ro  LOGIN PASSWORD '${RO_PASSWORD}';
SQL

for db in retail_dev retail_standard retail_fixture retail_lab airflow; do
  "${PSQL[@]}" -d postgres -c "CREATE DATABASE $db OWNER retail_etl;"
done

for db in retail_dev retail_standard retail_fixture; do
  "${PSQL[@]}" -d "$db" <<SQL
SET ROLE retail_etl;
\i ${SQL_DIR}/00_common.sql
RESET ROLE;
GRANT CONNECT ON DATABASE $db TO retail_ro;
GRANT USAGE ON SCHEMA raw,stg,oltp,dwh,mart,ops TO retail_ro;
GRANT SELECT ON ALL TABLES IN SCHEMA raw,stg,oltp,dwh,mart,ops TO retail_ro;
ALTER DEFAULT PRIVILEGES FOR ROLE retail_etl IN SCHEMA raw,stg,oltp,dwh,mart,ops
  GRANT SELECT ON TABLES TO retail_ro;
SQL
done
echo "init done"
