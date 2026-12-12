#!/usr/bin/env bash
# Benchmark of the full path (empty DB -> reconcile) with fixed resources (see cpus/mem_limit in docker-compose.yml).
#
#   bash bench/run_benchmark.sh                      # dev x3 and standard x3 (baseline)
#   BENCH_COMPARE_DS=standard bash bench/run_benchmark.sh   # + same data with work_mem=64MB, x3  (ONE variable)
#
# Raw CSV: docs/evidence/bench/raw.csv   Summary: docs/evidence/bench/results.md  (python bench/summarize.py)
# Run it alone: no Airflow, no CDC lab, no other load. Needs: make up (postgres healthy), data/<dataset>/ present.
set -Eeuo pipefail
cd "$(dirname "${BASH_SOURCE[0]}")/.."
OUT=docs/evidence/bench; mkdir -p "$OUT"
REPS="${BENCH_REPS:-3}"
DATASETS="${BENCH_DATASETS:-dev standard}"
COMPARE_DS="${BENCH_COMPARE_DS:-}"          # dataset for the work_mem comparison; empty = skip
RAW="$OUT/raw.csv"
[[ -f "$RAW" ]] || echo "dataset,variant,rep,total_s,rows_in,rows_per_s,peak_mem_mib,avg_cpu_pct,db_size_mib,volume_mib,ingest_s,validate_s,transform_s,reconcile_s" > "$RAW"

{
  echo "captured_at_utc=$(date -u +%FT%TZ)"; echo "git_commit=$(git rev-parse --short HEAD 2>/dev/null || echo n/a)"
  echo "os=$(uname -sr)"; echo "cpus_host=$(nproc 2>/dev/null || echo n/a)"
  echo "docker=$(docker --version)"; docker compose version; docker info --format 'docker_cpus={{.NCPU}} docker_mem_bytes={{.MemTotal}}' 2>/dev/null || true
  echo "images: $(docker compose config --images | sort -u | tr '\n' ' ')"
  echo "seed=42 rows_dev=10000 rows_standard=1000000 (tools/generate.py)"
} > "$OUT/environment.txt"

psql_pg() { docker compose exec -T postgres bash -c "psql -At -U \$POSTGRES_USER -d $1 -c \"$2\""; }

one_run() {   # one_run <dataset> <variant> <rep> [PGOPTIONS]
  local ds=$1 variant=$2 rep=$3 pgopt=${4:-}
  echo ">>> $ds / $variant / run $rep"
  bash scripts/reset_db.sh "$ds" >/dev/null
  local stats="$OUT/.stats_${ds}_${variant}_${rep}.csv"; : > "$stats"
  ( while true; do
      echo '#tick' >> "$stats"; docker stats --no-stream --format '{{.Name}},{{.CPUPerc}},{{.MemUsage}}' >> "$stats" 2>/dev/null || true; sleep 2
    done ) & local sampler=$!
  local t0 rc=0; t0=$(date +%s.%N)
  docker compose --profile etl run --rm -T -e DATASET="$ds" -e PGOPTIONS="$pgopt" etl bash scripts/run_pipeline.sh >"$OUT/.run_${ds}_${variant}_${rep}.log" 2>&1 || rc=$?
  local t1; t1=$(date +%s.%N)
  kill "$sampler" 2>/dev/null || true; wait "$sampler" 2>/dev/null || true
  [[ $rc -eq 0 ]] || { echo "run failed (exit $rc), log: $OUT/.run_${ds}_${variant}_${rep}.log" >&2; return "$rc"; }
  python3 bench/summarize.py row "$ds" "$variant" "$rep" "$t0" "$t1" "$stats" \
    "$(psql_pg "retail_$ds" "SELECT COALESCE(round(pg_database_size('retail_$ds')/1048576.0,1),0)")" \
    "$(docker compose exec -T postgres du -sm /var/lib/postgresql/data | awk '{print $1}')" \
    "$(psql_pg "retail_$ds" "SELECT string_agg(coalesce(d,0)::text, ',' ORDER BY s) FROM (SELECT s, (SELECT sum(duration_s) FROM (SELECT DISTINCT ON (batch_id, stage) duration_s FROM ops.pipeline_run WHERE status='SUCCESS' AND stage=s ORDER BY batch_id, stage, run_id) x) d FROM unnest(ARRAY['ingest','validate','transform','reconcile']) s) t")" \
    "$(psql_pg "retail_$ds" "SELECT COALESCE(sum(rows_in),0) FROM (SELECT DISTINCT ON (batch_id, stage) rows_in FROM ops.pipeline_run WHERE status='SUCCESS' AND stage='ingest' ORDER BY batch_id, stage, run_id) x")" \
    >> "$RAW"
  rm -f "$stats"
}

for ds in $DATASETS; do for r in $(seq 1 "$REPS"); do one_run "$ds" baseline "$r"; done; done
if [[ -n "$COMPARE_DS" ]]; then
  for r in $(seq 1 "$REPS"); do one_run "$COMPARE_DS" work_mem64 "$r" "-c work_mem=64MB"; done
fi
python3 bench/summarize.py table "$RAW" > "$OUT/results.md"
echo "done: $OUT/results.md"
