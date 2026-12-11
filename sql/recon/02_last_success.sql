-- ops.v_last_success — last successful run per pipeline stage.
-- Owned by P4 (recon/api). Read-only consumers: /health endpoint.
CREATE OR REPLACE VIEW ops.v_last_success AS
SELECT
    stage,
    max(finished_at) FILTER (WHERE status = 'SUCCESS') AS last_success_at,
    max(finished_at) FILTER (WHERE status = 'FAILED')  AS last_failure_at,
    count(*) FILTER (WHERE status = 'SUCCESS')         AS success_runs,
    count(*) FILTER (WHERE status = 'FAILED')          AS failed_runs
FROM ops.pipeline_run
GROUP BY stage;
