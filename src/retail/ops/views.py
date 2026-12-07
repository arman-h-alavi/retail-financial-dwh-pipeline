"""Install the operations views after sql/00_common.sql has been applied."""

from retail.ops.common_api import connect


def install() -> None:
    with connect() as conn:
        # The same columns as the placeholder of this view in sql/00_common.sql: CREATE OR REPLACE
        # VIEW cannot rename a column, so a database initialised with that file would refuse others.
        conn.execute("""
            CREATE OR REPLACE VIEW ops.v_last_success AS
            SELECT batch_id, stage, max(finished_at) AS last_success_at
            FROM ops.pipeline_run
            WHERE status = 'SUCCESS'
            GROUP BY batch_id, stage
        """)
        conn.execute("""
            CREATE OR REPLACE VIEW ops.v_pipeline_status AS
            SELECT DISTINCT ON (batch_id, stage)
                batch_id, stage, run_id, status, started_at, finished_at, duration_s,
                rows_in, rows_valid, rows_rejected, rows_duplicate, message, triggered_by
            FROM ops.pipeline_run
            ORDER BY batch_id, stage, started_at DESC, run_id DESC
        """)

    # The views are committed first: they are needed even where the API role is not usable yet.
    with connect() as conn:
        conn.execute("GRANT USAGE ON SCHEMA ops TO retail_ro")
        conn.execute("GRANT SELECT ON ops.v_last_success TO retail_ro")
        # GRANT only warns when the current role may not grant, for example on a schema it does not own.
        readable = conn.execute("""
            SELECT has_schema_privilege('retail_ro', 'ops', 'USAGE')
               AND has_table_privilege('retail_ro', 'ops.v_last_success', 'SELECT')
        """).fetchone()[0]
        if not readable:
            raise RuntimeError("retail_ro cannot read ops.v_last_success: run retail.ops.views as the owner "
                               "of schema ops (retail_etl in the team contract)")


if __name__ == "__main__":
    install()
