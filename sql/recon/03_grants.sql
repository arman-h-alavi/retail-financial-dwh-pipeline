-- Read-only grants for the API role (retail_ro). Owned by P4.
GRANT USAGE ON SCHEMA mart TO retail_ro;
GRANT SELECT ON ALL TABLES IN SCHEMA mart TO retail_ro;
GRANT USAGE ON SCHEMA ops TO retail_ro;
GRANT SELECT ON ops.v_last_success TO retail_ro;
GRANT SELECT ON ops.reconciliation_result TO retail_ro;
GRANT SELECT ON ops.pipeline_run TO retail_ro;
