-- PLACEHOLDER: ops.* columns must be matched to 00_TEAM_CONTRACT.md section 7.5
CREATE SCHEMA IF NOT EXISTS raw;
CREATE SCHEMA IF NOT EXISTS stg;
CREATE SCHEMA IF NOT EXISTS oltp;
CREATE SCHEMA IF NOT EXISTS dwh;
CREATE SCHEMA IF NOT EXISTS mart;
CREATE SCHEMA IF NOT EXISTS ops;

CREATE TABLE IF NOT EXISTS ops.batch (
  batch_id     int PRIMARY KEY,
  period_start timestamptz NOT NULL,
  period_end   timestamptz NOT NULL,
  CHECK (period_start < period_end)
);
INSERT INTO ops.batch VALUES
  (1,'2025-01-01T00:00:00Z','2025-01-21T00:00:00Z'),
  (2,'2025-01-21T00:00:00Z','2025-02-10T00:00:00Z'),
  (3,'2025-02-10T00:00:00Z','2025-03-02T00:00:00Z')
ON CONFLICT (batch_id) DO NOTHING;

CREATE TABLE IF NOT EXISTS ops.file_load (
  file_name text NOT NULL, batch_id int, sha256 text NOT NULL,
  row_count bigint NOT NULL, loaded_at timestamptz NOT NULL DEFAULT now(),
  PRIMARY KEY (file_name, batch_id)
);

CREATE TABLE IF NOT EXISTS ops.pipeline_run (
  run_id bigserial PRIMARY KEY,
  batch_id int NOT NULL, stage text NOT NULL,
  status text NOT NULL CHECK (status IN ('RUNNING','SUCCESS','FAILED')),
  rows_in bigint, rows_valid bigint, rows_rejected bigint, rows_duplicate bigint,
  duration_s numeric, message text, triggered_by text,
  started_at timestamptz NOT NULL DEFAULT now(), finished_at timestamptz
);

CREATE TABLE IF NOT EXISTS ops.reconciliation_result (
  id bigserial PRIMARY KEY,
  batch_id int NOT NULL, level text NOT NULL, level_value text NOT NULL,
  metric text NOT NULL, source_value bigint, dwh_value bigint,
  diff bigint, passed boolean, checked_at timestamptz NOT NULL DEFAULT now()
);

CREATE OR REPLACE VIEW ops.v_last_success AS
  SELECT batch_id, stage, max(finished_at) AS last_success_at
  FROM ops.pipeline_run WHERE status='SUCCESS' GROUP BY batch_id, stage;
