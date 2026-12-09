"""Retail batch pipeline: one DagRun per 20-day batch, four stages, strict batch order."""

from datetime import timedelta

import pendulum
from airflow import DAG
from airflow.exceptions import AirflowFailException
from airflow.operators.bash import BashOperator
from airflow.timetables.interval import DeltaDataIntervalTimetable

BATCH_START = pendulum.datetime(2025, 1, 1, tz="UTC")
BATCH_LENGTH = timedelta(days=20)
BATCH_COUNT = 3
DAG_END = BATCH_START + (BATCH_COUNT - 1) * BATCH_LENGTH  # Latest allowed logical start, inclusive.
RETRIES = 2
RETRY_DELAY = timedelta(seconds=30)

COMMANDS = {
    "ingest": 'python -m retail.ingest load --batch "$BATCH_ID"',
    "validate": 'python -m retail.ingest validate --batch "$BATCH_ID"',
    "transform": 'python -m retail.dwh load --batch "$BATCH_ID"',
    "reconcile": 'python -m retail.recon run --batch "$BATCH_ID"',
}

DOC = """
One DagRun loads one batch: logical dates 2025-01-01, 2025-01-21 and 2025-02-10 (UTC).

* Run it by unpausing the DAG (the scheduler creates the three runs in order) or with
  `airflow dags backfill`.
* **Do not use "Trigger DAG" or `airflow dags test`.** A manual run has a data interval that
  ends at its logical date, so it would address the wrong batch; such runs are rejected. A run
  triggered for a date after 2025-02-10 has no tasks and turns green without loading anything.
* A rejected manual run on the date of a batch occupies that date (`airflow dags test` even
  replaces the DagRun that was there). Delete it under Browse > DAG Runs, then run that batch
  with `airflow dags backfill`; a backfill on top of it would reuse it and be rejected again.
* A batch starts only after the previous batch succeeded. Recovery steps are in
  `docs/03_orchestration_cdc.md`.
"""


def batch_id(interval_start, logical_date=None):
    """Batch number of a data interval. Only the three scheduled or backfilled intervals are valid."""
    if interval_start is None:
        raise AirflowFailException("Use a scheduled interval or backfill for the retail pipeline")
    if logical_date is not None and logical_date != interval_start:
        # Airflow gives a manual or test run the interval that ENDS at its logical date.
        raise AirflowFailException(
            f"Manual and test DagRuns are not supported: this data interval starts at {interval_start}, "
            f"not at the logical date {logical_date}. Delete this DagRun (Browse > DAG Runs), then run "
            "the batch with `airflow dags backfill`, using the start date of the batch for both dates."
        )
    elapsed = (interval_start - BATCH_START).total_seconds()
    offset, remainder = divmod(elapsed, BATCH_LENGTH.total_seconds())
    if remainder or offset not in range(BATCH_COUNT):
        raise AirflowFailException(f"Unsupported retail batch start: {interval_start}")
    return int(offset) + 1


def prior_batch_succeeded(interval_start, previous_success):
    """True when the latest earlier successful DagRun is the one of the previous batch."""
    return batch_id(interval_start) == 1 or previous_success == interval_start - BATCH_LENGTH


def stage_command(stage):
    """Bash script of one task. Every value reaches it through the templated ``env``."""
    wrapper = f'python -m retail.ops.run_stage --stage {stage} --batch "$BATCH_ID"'
    real_follow_up = ""
    mock_follow_up = ""
    gate = ""
    if stage == "transform":
        real_follow_up = " --then 'python -m retail.mart refresh'"
        mock_follow_up = " --then 'python -m retail.ops.mock_stage mart'"
    if stage == "ingest":
        # Two checks keep the batches in order. Airflow's own history is checked here; the
        # wrapper then asks the dataset database, which may have been restored or recreated
        # underneath an older Airflow history. Either refusal is recorded in ops.pipeline_run.
        gate = f'''
if [[ "$PRIOR_BATCH_SUCCEEDED" != True ]]; then
    exec {wrapper} --blocked "the previous batch has no successful DagRun in Airflow"
fi
'''
        wrapper += " --require-previous-batch"
    return f'''set -euo pipefail
if [[ -n "${{RETAIL_PROJECT_ROOT:-}}" ]]; then
    cd -- "$RETAIL_PROJECT_ROOT"
fi
{gate}
if [[ "${{RETAIL_OPS_MOCK:-0}}" == 1 ]]; then
    echo "RETAIL_OPS_MOCK=1: running the stage double instead of the team command" >&2
    exec {wrapper}{mock_follow_up} -- python -m retail.ops.mock_stage {stage}
fi
exec {wrapper}{real_follow_up} -- {COMMANDS[stage]}
'''


def make_dag(dataset):
    with DAG(
        dag_id=f"retail_batch_pipeline_{dataset}",
        start_date=BATCH_START,
        end_date=DAG_END,
        schedule=DeltaDataIntervalTimetable(BATCH_LENGTH),
        catchup=True,
        max_active_runs=1,
        default_args={
            "depends_on_past": True,
            "retries": RETRIES,
            "retry_delay": RETRY_DELAY,
        },
        user_defined_macros={"retail_batch_id": batch_id, "prior_batch_succeeded": prior_batch_succeeded},
        doc_md=DOC,
        tags=["retail", dataset],
    ) as dag:
        tasks = []
        for stage in COMMANDS:
            tasks.append(BashOperator(
                task_id=stage,
                bash_command=stage_command(stage),
                # ingest is ordered by its gate instead, which is stricter (the whole previous
                # DagRun must have succeeded). A task that waits on depends_on_past never
                # finishes, and Airflow does not fail such a run as deadlocked: the run of a
                # blocked batch would stay RUNNING and keep the only max_active_runs slot.
                depends_on_past=stage != "ingest",
                append_env=True,
                do_xcom_push=False,
                skip_on_exit_code=None,
                env={
                    "DATASET": dataset,
                    "BATCH_ID": "{{ retail_batch_id(data_interval_start, logical_date) }}",
                    "RETAIL_TRIGGERED_BY": "{{ run_id }}",
                    "PRIOR_BATCH_SUCCEEDED": "{{ prior_batch_succeeded(data_interval_start, prev_data_interval_start_success) }}",
                },
            ))
        ingest, validate, transform, reconcile = tasks
        ingest >> validate >> transform >> reconcile
    return dag


retail_batch_pipeline_dev = make_dag("dev")
retail_batch_pipeline_standard = make_dag("standard")
