#!/usr/bin/env bash
# Controlled connection error + permission error with diagnosis and fix.
# Output: docs/evidence/linux/connection_error.txt   (needs: make up; docker image built from docker/Dockerfile)
set -uo pipefail
cd "$(dirname "${BASH_SOURCE[0]}")/.."
out="${1:-docs/evidence/linux/connection_error.txt}"; mkdir -p "$(dirname "$out")"
run() { echo; echo "\$ $*"; "$@" 2>&1; echo "(exit $?)"; }
ETL=(docker compose --profile etl run --rm -T)
PROBE='from retail.common import connect; c=connect(); print("connected as", c.execute("select current_user").fetchone()[0])'
DNS='import socket,sys; h=sys.argv[1]
try: print(h, "->", socket.gethostbyname(h))
except OSError as e: print(h, "-> cannot resolve:", e)'
PORT='import socket,sys; h,p=sys.argv[1],int(sys.argv[2]); s=socket.socket(); s.settimeout(3)
try: s.connect((h,p)); print("tcp", h, p, "OPEN")
except OSError as e: print("tcp", h, p, "FAILED:", e)'
{
  echo "# captured_at_utc=$(date -u +%FT%TZ)"
  echo; echo "=== 1. SYMPTOM: etl container started with PGHOST=localhost cannot reach the database"
  run "${ETL[@]}" -e PGHOST=localhost etl python -c "$PROBE"
  echo; echo "=== 2. DIAGNOSIS"
  run "${ETL[@]}" -e PGHOST=localhost etl python -c "$DNS" localhost
  run "${ETL[@]}" etl python -c "$DNS" postgres
  run "${ETL[@]}" etl python -c "$PORT" localhost 5432
  run "${ETL[@]}" etl python -c "$PORT" postgres 5432
  run docker compose exec -T postgres pg_isready -h localhost -U postgres
  echo "# cause: inside a container 'localhost' is the container itself; the database is the service 'postgres'"
  echo; echo "=== 3. FIX: use the Compose service name"
  run "${ETL[@]}" -e PGHOST=postgres etl python -c "$PROBE"
  echo; echo "=== 4. PERMISSION ERROR: retail_ro must not write"
  run "${ETL[@]}" etl python -c "
from retail.common import connect
c = connect(readonly=True)
print('read ok:', c.execute('select count(*) from ops.batch').fetchone()[0], 'batches')
c.execute('insert into ops.batch values (9, now(), now())')"
  echo "# expected: psycopg.errors.InsufficientPrivilege / read-only transaction; fix = use the ETL role for writes"
} | tee "$out"
