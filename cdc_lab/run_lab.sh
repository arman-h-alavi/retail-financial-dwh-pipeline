#!/usr/bin/env bash
# CDC lab (acceptance test 7): capture one INSERT, one UPDATE and one DELETE of
# cdc_lab.customer_contact through a logical replication slot (plugin test_decoding) in
# database retail_lab, check what was decoded and keep the logs as evidence.
#
# Usage: cdc_lab/run_lab.sh [evidence folder]        default: docs/evidence/cdc
# Needs: psql, wal_level=logical, a role with REPLICATION that may create objects in retail_lab.
set -euo pipefail

root=$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")/.." && pwd)
evidence=${1:-"$root/docs/evidence/cdc"}
# Creating a logical slot waits for every transaction that is open in the cluster.
timeout=${CDC_LAB_TIMEOUT:-120s}
slot="retail_cdc_$$_${RANDOM}"
export PGTZ=UTC PGCLIENTENCODING=UTF8
psql_cmd=(psql -X -v ON_ERROR_STOP=1 -d retail_lab)

# The logs reach the evidence folder only after every check has passed.
work=$(mktemp -d)
trap 'rm -rf -- "$work"' EXIT

fail() {
    echo "CDC lab FAILED: $*" >&2
    echo "The evidence in $evidence was not changed." >&2
    exit 1
}

run_sql() {  # run_sql <log name> <psql arguments...>
    local log="$work/$1"
    shift
    # tr keeps the log LF-only when psql runs on Windows; pipefail still reports a psql error.
    if ! "${psql_cmd[@]}" -a "$@" 2>&1 | tr -d '\r' > "$log"; then
        cat -- "$log" >&2
        return 1
    fi
    cat -- "$log"
}

preflight=$("${psql_cmd[@]}" -At -F ' ' -c "
    SELECT current_setting('wal_level'),
           (SELECT rolreplication OR rolsuper FROM pg_roles WHERE rolname = current_user),
           current_setting('max_replication_slots')::int - (SELECT count(*) FROM pg_replication_slots)
") || fail "cannot query database retail_lab with the PG* connection settings"
read -r wal_level may_replicate free_slots <<<"${preflight//$'\r'/}"
[[ $wal_level == logical ]] ||
    fail "wal_level is '$wal_level'; logical decoding needs wal_level=logical and a server restart"
[[ $may_replicate == t ]] ||
    fail "the connecting role needs the REPLICATION attribute (ALTER ROLE ... REPLICATION)"
(( free_slots > 0 )) || fail "every replication slot is in use (max_replication_slots)"

# The same limit as below: ALTER TABLE waits for every session that still uses the lab table.
# The file is read from stdin, so that psql does not write its local path into the log.
run_sql setup.log -c "SET statement_timeout = '$timeout'" -f - < "$root/sql/90_cdc_lab.sql" ||
    fail "sql/90_cdc_lab.sql did not run. If a statement timed out, another session holds the lab table (an open transaction in retail_lab): close it, or raise CDC_LAB_TIMEOUT."

run_sql logical_decoding.log -v "slot=$slot" -v "timeout=$timeout" -f - <<'SQL' || fail "the decoding session stopped with an error. If the slot was not created within the timeout, a transaction is open somewhere in the cluster: run the lab while no ETL load is running, or raise CDC_LAB_TIMEOUT."
-- A commit must be flushed to the WAL before the slot is read, whatever the server default is.
SET synchronous_commit = on;
SET statement_timeout = :'timeout';
SHOW server_version;
SHOW wal_level;

-- A temporary slot disappears with this session, also when a statement below fails.
SELECT slot_name, lsn FROM pg_create_logical_replication_slot(:'slot', 'test_decoding', true);
SELECT slot_name, plugin, slot_type, temporary, active FROM pg_replication_slots WHERE slot_name = :'slot';

INSERT INTO cdc_lab.customer_contact (customer_id, email)
VALUES (:'slot', 'old@example.invalid') RETURNING id \gset
UPDATE cdc_lab.customer_contact SET email = 'new@example.invalid', updated_at = clock_timestamp()
WHERE id = :id;
DELETE FROM cdc_lab.customer_contact WHERE id = :id;

SELECT lsn, xid, data FROM pg_logical_slot_get_changes(:'slot', NULL, NULL)
WHERE data LIKE 'table cdc_lab.customer_contact:%' AND strpos(data, :'slot') > 0;

SELECT pg_drop_replication_slot(:'slot');
SELECT count(*) AS remaining_lab_slots FROM pg_replication_slots WHERE slot_name = :'slot';
SELECT NOT EXISTS (SELECT 1 FROM pg_replication_slots WHERE slot_name = :'slot') AS slot_removed \gset
\if :slot_removed
  \echo CDC_SLOT_REMOVED
\endif
SQL

# The three decoded rows of this run, in WAL order. Only they carry the slot name as customer_id.
mapfile -t events < <(grep -F -- "customer_id[text]:'$slot'" "$work/logical_decoding.log" || true)
row='^ *[0-9A-F]+/[0-9A-F]+ +\| +[0-9]+ +\| table cdc_lab\.customer_contact: '
mark="customer_id\\[text\\]:'$slot'"
old="email\\[text\\]:'old@example\\.invalid'"
new="email\\[text\\]:'new@example\\.invalid'"

failed=0
check() {  # check <what> <text> <extended regular expression>
    if [[ $2 =~ $3 ]]; then
        echo "ok: $1"
    else
        echo "FAILED: $1"
        failed=1
    fi
}
{
    echo "captured_at_utc=$(date -u +%Y-%m-%dT%H:%M:%SZ)"
    echo "database=retail_lab"
    echo "wal_level=$wal_level"
    echo "slot=$slot (temporary, plugin test_decoding)"
    check "exactly three events were decoded for this run" "${#events[@]}" '^3$'
    check "INSERT has an LSN and the new row" "${events[0]-}" "${row}INSERT: .*${mark} ${old}"
    check "UPDATE has an LSN, the row before (old-key) and the row after (new-tuple)" "${events[1]-}" \
        "${row}UPDATE: old-key: .*${mark} ${old}.* new-tuple: .*${mark} ${new}"
    check "DELETE has an LSN and the deleted row" "${events[2]-}" "${row}DELETE: .*${mark} ${new}"
    check "the replication slot was dropped" "$(grep -Fxc 'CDC_SLOT_REMOVED' "$work/logical_decoding.log" || true)" '^1$'
} > "$work/summary.txt"
if (( failed )); then
    cat -- "$work/summary.txt" >&2
    fail "the decoded changes are not the expected ones"
fi
echo "result=PASSED" >> "$work/summary.txt"
cat -- "$work/summary.txt"

mkdir -p -- "$evidence"
cp -- "$work/setup.log" "$work/logical_decoding.log" "$work/summary.txt" "$evidence/"
echo "Verified INSERT, UPDATE (before/after), DELETE and slot cleanup. Evidence: $evidence"
