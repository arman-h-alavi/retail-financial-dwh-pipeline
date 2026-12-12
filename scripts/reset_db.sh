#!/usr/bin/env bash
# Recreate retail_<dataset> empty (owner retail_etl, schemas + ops tables + retail_ro grants)
# inside the Compose postgres container. Used by the benchmark. Usage: bash scripts/reset_db.sh dev|standard
set -Eeuo pipefail
cd "$(dirname "${BASH_SOURCE[0]}")/.."
ds="${1:?usage: reset_db.sh dev|standard}"
case "$ds" in dev|standard) ;; *) echo "dataset must be dev or standard" >&2; exit 2;; esac
db="retail_${ds}"
docker compose exec -T postgres bash -s "$db" <<'INNER'
set -Eeuo pipefail
db="$1"
P=(psql -v ON_ERROR_STOP=1 -U "$POSTGRES_USER")
"${P[@]}" -d postgres -c "DROP DATABASE IF EXISTS $db WITH (FORCE)" -c "CREATE DATABASE $db OWNER retail_etl TEMPLATE template0"
"${P[@]}" -d "$db" <<SQL
SET ROLE retail_etl;
\i /sql/00_common.sql
RESET ROLE;
GRANT CONNECT ON DATABASE $db TO retail_ro;
GRANT USAGE ON SCHEMA raw,stg,oltp,dwh,mart,ops TO retail_ro;
GRANT SELECT ON ALL TABLES IN SCHEMA raw,stg,oltp,dwh,mart,ops TO retail_ro;
ALTER DEFAULT PRIVILEGES FOR ROLE retail_etl IN SCHEMA raw,stg,oltp,dwh,mart,ops GRANT SELECT ON TABLES TO retail_ro;
SQL
INNER
echo "reset $db OK"
