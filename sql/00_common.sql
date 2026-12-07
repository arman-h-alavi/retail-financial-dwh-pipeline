-- Contract section 7.5 (ops DDL is fixed). Views (ops.v_*) belong to Person 3.
CREATE SCHEMA IF NOT EXISTS raw;
CREATE SCHEMA IF NOT EXISTS stg;
CREATE SCHEMA IF NOT EXISTS oltp;
CREATE SCHEMA IF NOT EXISTS dwh;
CREATE SCHEMA IF NOT EXISTS mart;
CREATE SCHEMA IF NOT EXISTS ops;

CREATE TABLE IF NOT EXISTS ops.batch (
  batch_id smallint PRIMARY KEY,
  period_start timestamptz NOT NULL,
  period_end timestamptz NOT NULL
);
INSERT INTO ops.batch (batch_id, period_start, period_end) VALUES
  (1, '2025-01-01T00:00:00Z', '2025-01-21T00:00:00Z'),
  (2, '2025-01-21T00:00:00Z', '2025-02-10T00:00:00Z'),
  (3, '2025-02-10T00:00:00Z', '2025-03-02T00:00:00Z')
ON CONFLICT (batch_id) DO NOTHING;

CREATE TABLE IF NOT EXISTS ops.file_load (
  source_file text PRIMARY KEY,
  batch_id smallint,
  sha256 text NOT NULL,
  row_count bigint NOT NULL,
  loaded_at timestamptz NOT NULL
);

CREATE TABLE IF NOT EXISTS ops.pipeline_run (
  run_id bigserial PRIMARY KEY,
  batch_id smallint,
  stage text NOT NULL CHECK (stage IN ('ingest','validate','transform','reconcile')),
  status text NOT NULL CHECK (status IN ('RUNNING','SUCCESS','FAILED')),
  started_at timestamptz NOT NULL,
  finished_at timestamptz,
  duration_s numeric,
  rows_in bigint,
  rows_valid bigint,
  rows_rejected bigint,
  rows_duplicate bigint,
  message text,
  triggered_by text
);

CREATE TABLE IF NOT EXISTS ops.reconciliation_result (
  recon_id bigserial PRIMARY KEY,
  run_ts timestamptz NOT NULL,
  up_to_batch smallint NOT NULL,
  level text NOT NULL CHECK (level IN ('TOTAL','CHANNEL','BATCH')),
  level_value text NOT NULL,
  metric text NOT NULL,
  source_value bigint NOT NULL,
  dwh_value bigint NOT NULL,
  diff bigint NOT NULL,
  passed boolean NOT NULL
);
