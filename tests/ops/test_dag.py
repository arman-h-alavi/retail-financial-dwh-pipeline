"""DAG tests. They need apache-airflow 2.10.x, but no database and no scheduler."""

import os
import shutil
import subprocess
from datetime import timedelta
from pathlib import Path

import pytest

pytest.importorskip("airflow", reason="the DAG tests need apache-airflow 2.10.x")

import pendulum  # noqa: E402  Installed with Airflow; imported after the guard so that its absence skips too.
from airflow.exceptions import AirflowFailException  # noqa: E402
from airflow.models import DagBag  # noqa: E402

from retail.ops import acceptance  # noqa: E402

DATASETS = ("dev", "standard")
CHAIN = ("ingest", "validate", "transform", "reconcile")
STARTS = [pendulum.datetime(2025, 1, 1, tz="UTC"), pendulum.datetime(2025, 1, 21, tz="UTC"),
          pendulum.datetime(2025, 2, 10, tz="UTC")]
BLOCKED = "the previous batch has no successful DagRun in Airflow"
STUB = '#!/bin/bash\n: > stub-ran-here\nprintf "%s\\n" "$@" > "$STUB_LOG"\nexit "${STUB_EXIT:-0}"\n'


@pytest.fixture(scope="module")
def dags():
    folder = Path(__file__).resolve().parents[2] / "dags"
    bag = DagBag(dag_folder=str(folder), include_examples=False)
    assert not bag.import_errors, bag.import_errors
    assert sorted(bag.dags) == [f"retail_batch_pipeline_{dataset}" for dataset in DATASETS]
    return bag.dags


@pytest.fixture(params=DATASETS)
def dag(dags, request):
    return dags[f"retail_batch_pipeline_{request.param}"]


@pytest.fixture(scope="module")
def bash():
    path = shutil.which("bash")
    if path is None or subprocess.run([path, "-c", "exit 0"], capture_output=True).returncode != 0:
        pytest.skip("bash is not available")
    return path


def context(start, previous_success, logical_date=None):
    return {"data_interval_start": start, "logical_date": logical_date or start,
            "prev_data_interval_start_success": previous_success, "run_id": f"backfill__{start.isoformat()}"}


def test_task_chain_and_operator_settings(dag):
    dataset = dag.dag_id.rsplit("_", 1)[1]
    assert dag.catchup and dag.max_active_runs == 1
    assert (dag.start_date, dag.end_date) == (STARTS[0], STARTS[-1])
    assert dag.default_args["depends_on_past"] is True
    assert sorted(dag.task_ids) == sorted(CHAIN)
    for current, following in zip(CHAIN, (*CHAIN[1:], None)):
        task = dag.get_task(current)
        assert task.downstream_task_ids == ({following} if following else set())
        # ingest is ordered by its gate; the others wait for the same task of the previous run.
        assert task.depends_on_past is (current != "ingest")
        assert task.retries == 2 and task.retry_delay == timedelta(seconds=30)
        # An empty list means that no exit code turns a failed stage into a skipped task.
        assert task.skip_on_exit_code == []
        assert task.append_env is True and task.do_xcom_push is False
        assert task.env["DATASET"] == dataset


def test_exactly_three_runs_and_single_batch_windows(dag):
    interval = None
    for start in STARTS:  # What the scheduler creates.
        interval = dag.next_dagrun_info(interval).data_interval
        assert (interval.start, interval.end) == (start, start + timedelta(days=20))
    assert dag.next_dagrun_info(interval) is None

    infos = list(dag.iter_dagrun_infos_between(STARTS[0], STARTS[-1]))  # What a full backfill creates.
    assert [info.logical_date for info in infos] == STARTS
    assert all(info.data_interval.start == info.logical_date for info in infos)
    for start in STARTS:  # The documented single-batch backfill: start date equals end date.
        assert [info.logical_date for info in dag.iter_dagrun_infos_between(start, start)] == [start]


def test_batch_number_of_an_interval(dag):
    batch_id = dag.user_defined_macros["retail_batch_id"]
    for number, start in enumerate(STARTS, 1):
        assert batch_id(start) == number
        assert batch_id(start, start) == number
    for unsupported in (STARTS[0] - timedelta(days=20), STARTS[-1] + timedelta(days=20),
                        STARTS[1] + timedelta(hours=1), None):
        with pytest.raises(AirflowFailException):
            batch_id(unsupported)


def test_manual_and_test_runs_are_rejected(dag):
    batch_id = dag.user_defined_macros["retail_batch_id"]
    # Airflow gives a run triggered for the Batch 2 date the interval of Batch 1.
    manual = dag.timetable.infer_manual_data_interval(run_after=STARTS[1])
    assert (manual.start, manual.end) == (STARTS[0], STARTS[1])
    with pytest.raises(AirflowFailException, match="Manual and test DagRuns are not supported"):
        batch_id(manual.start, STARTS[1])
    task = dag.get_task("ingest")
    with pytest.raises(AirflowFailException):
        task.render_template(task.env, context(manual.start, None, logical_date=STARTS[1]))


def test_gate_needs_the_run_of_the_previous_batch(dag):
    gate = dag.user_defined_macros["prior_batch_succeeded"]
    assert gate(STARTS[0], None)
    assert gate(STARTS[1], STARTS[0]) and gate(STARTS[2], STARTS[1])
    assert not gate(STARTS[1], None) and not gate(STARTS[2], None)
    assert not gate(STARTS[2], STARTS[0])  # The latest successful run belongs to an older batch.


def test_env_templates_render_for_each_batch(dag):
    dataset = dag.dag_id.rsplit("_", 1)[1]
    for stage in CHAIN:
        task = dag.get_task(stage)
        for number, start in enumerate(STARTS, 1):
            values = context(start, STARTS[number - 2] if number > 1 else None)
            assert task.render_template(task.env, values) == {
                "DATASET": dataset, "BATCH_ID": str(number), "RETAIL_TRIGGERED_BY": values["run_id"],
                "PRIOR_BATCH_SUCCEEDED": "True",
            }
        blocked = task.render_template(task.env, context(STARTS[2], STARTS[0]))
        assert (blocked["BATCH_ID"], blocked["PRIOR_BATCH_SUCCEEDED"]) == ("3", "False")


def run_task_script(bash, folder, task, **env):
    """Run a task's script with a stub ``python`` first on PATH. Returns the result and the stub's argv."""
    stub = folder / "bin"
    stub.mkdir(exist_ok=True)
    (stub / "python").write_text(STUB, encoding="utf-8", newline="\n")
    (stub / "python").chmod(0o755)
    log = folder / "argv.txt"
    log.unlink(missing_ok=True)
    full = {key: value for key, value in os.environ.items() if key not in ("RETAIL_OPS_MOCK", "RETAIL_PROJECT_ROOT")}
    full.update({"PATH": f"{stub}{os.pathsep}{os.environ['PATH']}", "STUB_LOG": log.as_posix(),
                 "BATCH_ID": "2", "PRIOR_BATCH_SUCCEEDED": "True", **env})
    result = subprocess.run([bash, "-c", task.bash_command], env=full, cwd=folder, capture_output=True, text=True)
    return result, log.read_text(encoding="utf-8").splitlines() if log.exists() else None


@pytest.mark.parametrize("stage", CHAIN)
@pytest.mark.parametrize("mock", [False, True])
def test_task_script_runs_the_wrapper_like_the_direct_engine(dags, bash, tmp_path, stage, mock):
    task = dags["retail_batch_pipeline_dev"].get_task(stage)
    result, argv = run_task_script(bash, tmp_path, task, **({"RETAIL_OPS_MOCK": "1"} if mock else {}))
    assert result.returncode == 0, result.stderr
    assert argv == acceptance.stage_argv(stage, 2, mock)[1:]
    assert ("RETAIL_OPS_MOCK=1" in result.stderr) is mock
    command = argv[argv.index("--") + 1:]
    if mock:
        assert command == ["python", "-m", "retail.ops.mock_stage", stage]
    assert ("--require-previous-batch" in argv) is (stage == "ingest")


def test_real_commands_follow_the_team_contract(dags, bash, tmp_path):
    expected = {
        "ingest": ["python", "-m", "retail.ingest", "load", "--batch", "2"],
        "validate": ["python", "-m", "retail.ingest", "validate", "--batch", "2"],
        "transform": ["python", "-m", "retail.dwh", "load", "--batch", "2"],
        "reconcile": ["python", "-m", "retail.recon", "run", "--batch", "2"],
    }
    for stage, command in expected.items():
        _, argv = run_task_script(bash, tmp_path, dags["retail_batch_pipeline_dev"].get_task(stage))
        assert argv[:6] == ["-m", "retail.ops.run_stage", "--stage", stage, "--batch", "2"]
        assert argv[argv.index("--") + 1:] == command
        follow_up = argv[argv.index("--then") + 1] if "--then" in argv else None
        assert follow_up == ("python -m retail.mart refresh" if stage == "transform" else None)


def test_blocked_batch_is_recorded_instead_of_run(dags, bash, tmp_path):
    task = dags["retail_batch_pipeline_dev"].get_task("ingest")
    result, argv = run_task_script(bash, tmp_path, task, PRIOR_BATCH_SUCCEEDED="False", STUB_EXIT="3")
    assert result.returncode == 3
    assert argv == ["-m", "retail.ops.run_stage", "--stage", "ingest", "--batch", "2", "--blocked", BLOCKED]
    # Only ingest carries the gate: the other stages are held back by depends_on_past.
    for stage in CHAIN[1:]:
        _, argv = run_task_script(bash, tmp_path, dags["retail_batch_pipeline_dev"].get_task(stage),
                                  PRIOR_BATCH_SUCCEEDED="False")
        assert "--blocked" not in argv


def test_task_script_returns_the_wrapper_exit_code(dags, bash, tmp_path):
    task = dags["retail_batch_pipeline_dev"].get_task("transform")
    result, _ = run_task_script(bash, tmp_path, task, STUB_EXIT="99")
    assert result.returncode == 99


def test_task_script_can_run_in_the_project_folder(dags, bash, tmp_path):
    task = dags["retail_batch_pipeline_dev"].get_task("reconcile")
    project = tmp_path / "project"
    project.mkdir()
    result, argv = run_task_script(bash, tmp_path, task, RETAIL_PROJECT_ROOT=project.as_posix())
    assert result.returncode == 0 and argv is not None
    assert (project / "stub-ran-here").exists()
    result, argv = run_task_script(bash, tmp_path, task, RETAIL_PROJECT_ROOT=(tmp_path / "missing").as_posix())
    assert result.returncode != 0 and argv is None


def test_direct_engine_plan_matches_the_dag(dag):
    assert [pendulum.parse(acceptance.BATCH_DATES[number]) for number in (1, 2, 3)] == STARTS
    assert acceptance.STAGES == CHAIN
    for stage in CHAIN:
        task = dag.get_task(stage)
        assert task.retries == acceptance.RETRIES
        # PRIOR_BATCH_SUCCEEDED is consumed by the task script itself, the rest by the command.
        assert set(task.env) == {*acceptance.STAGE_ENV, "PRIOR_BATCH_SUCCEEDED"}
