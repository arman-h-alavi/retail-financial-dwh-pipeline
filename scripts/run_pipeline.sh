#!/usr/bin/env bash
# Run the whole pipeline (batches 1->2->3) for ONE dataset, stage by stage, through run_stage
# (every attempt is recorded in ops.pipeline_run). Stops at the first failure.
#
# Usage: DATASET=dev|standard [BATCHES="1 2 3"] [SKIP_INIT=1] [DATA_DIR=data] bash scripts/run_pipeline.sh
#
# Exit codes
#    0  every stage of every batch succeeded and the database confirms it
#    2  bad usage (DATASET / BATCHES)
#   10  missing prerequisite (data files, tools, python)
#   11  database not reachable in time
#   12  dataset integrity check failed (SHA-256 vs MANIFEST.json)
#   13  init failed (ingest/dwh/mart init or ops views)
#   21  ingest failed     22  validate failed     23  transform failed     24  reconcile failed
#   25  a stage was blocked (previous batch not complete)
#   30  the database does not show all stages of all batches as SUCCESS
#  130  interrupted (Ctrl+C)   143  terminated
set -Eeuo pipefail

cd "$(dirname "${BASH_SOURCE[0]}")/.."

DATASET="${DATASET:-dev}"
BATCHES="${BATCHES:-1 2 3}"
PYTHON="${PYTHON:-python}"
DATA_DIR="${DATA_DIR:-data}"
export DATASET DATA_DIR DATA_ROOT="$DATA_DIR"

log()  { printf '[run_pipeline %s] %s\n' "$(date -u +%H:%M:%S)" "$*"; }
die()  { local code=$1; shift; log "ERROR: $*" >&2; exit "$code"; }
trap 'rc=$?; log "FAILED (exit $rc) at line $LINENO: $BASH_COMMAND" >&2' ERR
trap 'log "interrupted" >&2; exit 130' INT
trap 'log "terminated" >&2; exit 143' TERM

# --- 1. usage and prerequisites -------------------------------------------------------------
case "$DATASET" in dev|standard) ;; *) die 2 "DATASET must be dev or standard, got '$DATASET'";; esac
for b in $BATCHES; do case "$b" in 1|2|3) ;; *) die 2 "BATCHES may only contain 1 2 3, got '$b'";; esac; done
command -v "$PYTHON" >/dev/null || die 10 "'$PYTHON' not found on PATH"
"$PYTHON" -c "import retail.common, retail.ops.run_stage" 2>/dev/null \
  || die 10 "package 'retail' is not importable (pip install -e . or PYTHONPATH=src)"
DDIR="$DATA_DIR/$DATASET"
[[ -d "$DDIR" ]]                   || die 10 "data folder $DDIR does not exist"
[[ -f "$DDIR/MANIFEST.json" ]]     || die 10 "$DDIR/MANIFEST.json is missing"
[[ -f tools/verify_integrity.py ]] || die 10 "tools/verify_integrity.py is missing"

# --- 2. wait for the database ----------------------------------------------------------------
log "waiting for the database (dataset=$DATASET)"
ready=0
for _ in $(seq 1 "${DB_WAIT_TRIES:-60}"); do
  if "$PYTHON" -c "from retail.common import connect; connect().close()" 2>/dev/null; then ready=1; break; fi
  sleep 2
done
[[ $ready -eq 1 ]] || die 11 "database not reachable (check PGHOST/PGPORT/PGPASSWORD and 'docker compose ps')"

# --- 3. dataset integrity --------------------------------------------------------------------
log "verifying SHA-256 of $DDIR"
"$PYTHON" tools/verify_integrity.py "$DDIR" >/dev/null || die 12 "integrity check failed for $DDIR"

# --- 4. init (idempotent) --------------------------------------------------------------------
if [[ "${SKIP_INIT:-0}" != 1 ]]; then
  log "init: ingest, dwh, mart, ops views"
  { "$PYTHON" -m retail.ingest init && "$PYTHON" -m retail.dwh init \
      && "$PYTHON" -m retail.mart init && "$PYTHON" -m retail.ops.views; } >/dev/null || die 13 "init failed"
fi

# --- 5. batches ------------------------------------------------------------------------------
before="$("$PYTHON" -m retail.ops.report --last-run-id | tail -n 1)"
[[ "$before" =~ ^[0-9]+$ ]] || before=0
log "last run_id before this run: $before"

stage_code() { case "$1" in ingest) echo 21;; validate) echo 22;; transform) echo 23;; reconcile) echo 24;; esac; }

run_one() {  # run_one <stage> <batch>  (same argv as the Airflow DAG / acceptance.stage_argv)
  local stage=$1 batch=$2 rc=0
  local -a argv=("$PYTHON" -m retail.ops.run_stage --stage "$stage" --batch "$batch")
  local -a cmd
  case "$stage" in
    ingest)    argv+=(--require-previous-batch); cmd=("$PYTHON" -m retail.ingest load) ;;
    validate)  cmd=("$PYTHON" -m retail.ingest validate) ;;
    transform) argv+=(--then "$PYTHON -m retail.mart refresh"); cmd=("$PYTHON" -m retail.dwh load) ;;
    reconcile) cmd=("$PYTHON" -m retail.recon run) ;;
  esac
  local t0=$SECONDS
  "${argv[@]}" -- "${cmd[@]}" --batch "$batch" >/dev/null && rc=0 || rc=$?
  if [[ $rc -eq 0 ]]; then
    log "batch $batch  $stage  OK  ($((SECONDS - t0)) s)"
  elif [[ $rc -eq 3 ]]; then
    die 25 "batch $batch $stage was BLOCKED (previous batch is not complete)"
  else
    die "$(stage_code "$stage")" "batch $batch $stage FAILED (exit $rc); see: python -m retail.ops.report"
  fi
}

T0=$SECONDS
for b in $BATCHES; do
  for s in ingest validate transform reconcile; do run_one "$s" "$b"; done
done

# --- 6. ask the database, not the exit codes -------------------------------------------------
if [[ "$BATCHES" == "1 2 3" ]]; then
  "$PYTHON" -m retail.ops.report --require-complete --since "$before" \
    || die 30 "the database does not show every stage of every batch as SUCCESS"
fi
log "DONE: dataset=$DATASET batches=[$BATCHES] in $((SECONDS - T0)) s"
