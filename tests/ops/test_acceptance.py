import _thread
import hashlib
import json
import os
import shlex
import signal
import sys
import threading
import time
from contextlib import contextmanager
from datetime import datetime
from pathlib import Path
from types import SimpleNamespace

import pytest

from retail.ops import acceptance


@pytest.fixture(autouse=True)
def dev_dataset(monkeypatch):
    monkeypatch.setenv("DATASET", "dev")
    for name in ("FAIL_AT", "FAIL_BATCH", "RETAIL_OPS_FAIL_ONCE", "RETAIL_OPS_FAULT_ID", "RETAIL_OPS_MOCK"):
        monkeypatch.delenv(name, raising=False)


@pytest.fixture(autouse=True)
def signal_handlers():
    """A stop makes the acceptance ignore SIGHUP from then on; the test process must not keep that."""
    numbers = [getattr(signal, name) for name in ("SIGHUP", "SIGINT", "SIGTERM") if hasattr(signal, name)]
    saved = {number: signal.getsignal(number) for number in numbers}
    yield
    for number, handler in saved.items():
        if handler is not None and signal.getsignal(number) != handler:
            signal.signal(number, handler)


def test_direct_engine_starts_every_python_with_its_own_interpreter():
    assert acceptance.runnable(acceptance.stage_argv("transform", 2, mock=False)) == [
        sys.executable, "-m", "retail.ops.run_stage", "--stage", "transform", "--batch", "2",
        "--then", shlex.join([sys.executable, "-m", "retail.mart", "refresh"]),
        "--", sys.executable, "-m", "retail.dwh", "load", "--batch", "2"]
    # The wrapper splits the follow-up again; a Windows path must survive that.
    windows = r"C:\Program Files\Python311\python.exe"
    assert shlex.split(shlex.join([windows, "-m", "retail.mart", "refresh"]))[0] == windows
    other = ["psql", "--version", "--", "pg_dump", "--version"]
    assert acceptance.runnable(other) == other


def test_stage_commands_of_the_direct_engine():
    wrapper = ["python", "-m", "retail.ops.run_stage"]
    assert acceptance.stage_argv("ingest", 2, mock=False) == [
        *wrapper, "--stage", "ingest", "--batch", "2", "--require-previous-batch",
        "--", "python", "-m", "retail.ingest", "load", "--batch", "2"]
    assert acceptance.stage_argv("transform", 3, mock=False) == [
        *wrapper, "--stage", "transform", "--batch", "3", "--then", "python -m retail.mart refresh",
        "--", "python", "-m", "retail.dwh", "load", "--batch", "3"]
    assert acceptance.stage_argv("transform", 1, mock=True) == [
        *wrapper, "--stage", "transform", "--batch", "1", "--then", "python -m retail.ops.mock_stage mart",
        "--", "python", "-m", "retail.ops.mock_stage", "transform"]
    assert acceptance.stage_argv("reconcile", 1, mock=False)[-6:] == ["python", "-m", "retail.recon", "run", "--batch", "1"]


def test_evidence_names_are_valid_on_every_platform():
    name = acceptance.safe_name("run_id=backfill__2025-01-21T00:00:00+00:00")
    assert name == "run_id=backfill__2025-01-21T00_00_00_00_00"
    assert all(character not in name for character in ':+<>"/\\|?*')


def test_evidence_folder_is_emptied_only_when_this_tool_owns_it(tmp_path):
    foreign = tmp_path / "foreign"
    foreign.mkdir()
    (foreign / "notes.txt").write_text("keep me", encoding="utf-8")
    with pytest.raises(RuntimeError, match="did not write"):
        acceptance.claim(foreign)
    assert (foreign / "notes.txt").exists()

    owned = tmp_path / "new" / "dev"
    acceptance.claim(owned)
    (owned / acceptance.MARK).write_text("result=PASSED\n", encoding="utf-8")
    (owned / "old_step.txt").write_text("stale", encoding="utf-8")
    (owned / "kept").mkdir()
    acceptance.claim(owned)
    assert [path.name for path in owned.iterdir()] == ["kept"]


def test_every_failed_attempt_must_show_the_cause():
    shows = lambda text: "the cause" in text  # noqa: E731
    acceptance.require_cause([("FAILED", "the cause"), ("FAILED", "the cause")], [], shows, "the fault")
    acceptance.require_cause([("FAILED", "exit 1"), ("FAILED", "the cause")], ["log with the cause", ""], shows, "x")
    with pytest.raises(RuntimeError, match="Attempt 2 failed for another reason"):
        acceptance.require_cause([("FAILED", "the cause"), ("FAILED", "lock timeout")], [], shows, "the fault")
    with pytest.raises(RuntimeError, match="Attempt 1"):
        acceptance.require_cause([("FAILED", "exit 1"), ("FAILED", "exit 1")], ["other", "the cause"], shows, "x")
    with pytest.raises(RuntimeError, match="cannot be matched"):
        acceptance.require_cause([("FAILED", "exit 1")] * 3, ["only one log"], shows, "x")


class Commands:
    """Fake run_attempt for the wrapper commands of the direct engine."""

    def __init__(self, codes=None):
        self.codes = codes or {}  # (batch, stage) -> exit codes of successive attempts.
        self.stops = {}  # (batch, stage) -> the exception that cuts that attempt short.
        self.calls = []

    def __call__(self, argv, env, timeout):
        stage = argv[argv.index("--stage") + 1]
        batch = int(argv[argv.index("--batch") + 1])
        assert argv[0] == sys.executable and set(acceptance.STAGE_ENV) <= set(env)
        assert (env["BATCH_ID"], env["DATASET"]) == (str(batch), "dev")  # The stage double reads BATCH_ID.
        self.calls.append((batch, stage, env.get("RETAIL_TRIGGERED_BY"), env.get("FAIL_AT")))
        if (batch, stage) in self.stops:
            return -15, f"partial output of {stage} {batch}\n", self.stops[(batch, stage)]
        codes = self.codes.get((batch, stage), [])
        code = codes.pop(0) if codes else 0
        return code, f"output of {stage} {batch}\n", None


@pytest.fixture
def direct(tmp_path, monkeypatch):
    scenario = acceptance.DirectScenario("rerun", tmp_path, mock=True, step_timeout=5.0)
    scenario._outputs = {}
    commands = Commands()
    monkeypatch.setattr(acceptance, "run_attempt", commands)
    return scenario, commands


def test_direct_engine_runs_the_stages_in_dag_order(direct, tmp_path):
    scenario, commands = direct
    scenario.run_batches(1, 2, "healthy")
    assert [(batch, stage) for batch, stage, *_ in commands.calls] == [
        (batch, stage) for batch in (1, 2) for stage in acceptance.STAGES]
    assert commands.calls[0][2] == "direct__2025-01-01T00:00:00+00:00"
    assert commands.calls[-1][2] == "direct__2025-01-21T00:00:00+00:00"
    assert (tmp_path / "healthy.batch1.state.txt").read_text() == "direct__2025-01-01T00:00:00+00:00\tsuccess\n"
    transcript = (tmp_path / "healthy.txt").read_text(encoding="utf-8")
    assert "[batch 2 transform attempt 1]\n$ python -m retail.ops.run_stage --stage transform --batch 2" in transcript
    assert sys.executable not in transcript  # No local path in the evidence.
    assert scenario.outputs("healthy", 2, "ingest") == ["output of ingest 2\n"]


def test_direct_engine_retries_like_the_dag(direct):
    scenario, commands = direct
    commands.codes[(2, "transform")] = [1, 0]
    scenario.run_batches(2, 2, "rerun", extra_env={"FAIL_AT": "transform"})
    stages = [stage for _, stage, *_ in commands.calls]
    assert stages == ["ingest", "validate", "transform", "transform", "reconcile"]
    assert all(fail_at == "transform" for *_, fail_at in commands.calls)
    assert len(scenario.outputs("rerun", 2, "transform")) == 2


def test_direct_engine_stops_after_the_last_attempt(direct, tmp_path):
    scenario, commands = direct
    commands.codes[(2, "transform")] = [1] * (acceptance.RETRIES + 1)
    scenario.run_batches(2, 3, "failed", failed=True)
    stages = [(batch, stage) for batch, stage, *_ in commands.calls]
    assert stages == [(2, "ingest"), (2, "validate")] + [(2, "transform")] * 3  # No reconcile, no Batch 3.
    assert (tmp_path / "failed.batch2.state.txt").read_text().endswith("\tfailed\n")
    assert (tmp_path / "failed.batch3.state.txt").read_text().endswith("\tnot started\n")
    assert "exit_code=1" in (tmp_path / "failed.txt").read_text(encoding="utf-8")


def test_direct_engine_checks_the_expected_outcome(direct):
    scenario, commands = direct
    with pytest.raises(RuntimeError, match="expected a failed run"):
        scenario.run_batches(1, 1, "should_fail", failed=True)
    commands.codes[(1, "ingest")] = [3, 3, 3]
    with pytest.raises(RuntimeError, match="expected a successful run"):
        scenario.run_batches(1, 1, "should_pass")


def test_direct_engine_keeps_the_evidence_of_a_step_that_timed_out(direct, tmp_path):
    scenario, commands = direct
    commands.stops[(1, "validate")] = acceptance.subprocess.TimeoutExpired("wrapper", 5.0)
    with pytest.raises(RuntimeError, match=r"batch 1 validate did not finish within 5 s and was stopped. See .*slow\.txt"):
        scenario.run_batches(1, 2, "slow")
    assert [(batch, stage) for batch, stage, *_ in commands.calls] == [(1, "ingest"), (1, "validate")]
    transcript = (tmp_path / "slow.txt").read_text(encoding="utf-8")
    assert "output of ingest 1\nexit_code=0" in transcript
    assert "partial output of validate 1\nexit_code=-15\n\nstopped after 5 s (--step-timeout)" in transcript
    # The batch that was cut short is not reported as successful.
    assert (tmp_path / "slow.batch1.state.txt").read_text().endswith("\tinterrupted\n")
    assert (tmp_path / "slow.batch2.state.txt").read_text().endswith("\tnot started\n")


def test_direct_engine_passes_a_termination_on_after_saving_the_transcript(direct, tmp_path):
    scenario, commands = direct
    commands.stops[(1, "ingest")] = SystemExit(143)
    with pytest.raises(SystemExit) as error:
        scenario.run_batches(1, 1, "terminated")
    assert error.value.code == 143
    assert "stopped by SystemExit" in (tmp_path / "terminated.txt").read_text(encoding="utf-8")


def test_an_attempt_returns_exit_code_and_output():
    code, output, stopped = acceptance.run_attempt(
        [sys.executable, "-c", "import sys; print('to stdout'); print('to stderr', file=sys.stderr); sys.exit(3)"],
        dict(os.environ), 60)
    assert (code, stopped) == (3, None)
    assert sorted(output.splitlines()) == ["to stderr", "to stdout"]


def test_an_attempt_that_outlives_the_timeout_is_stopped(monkeypatch):
    monkeypatch.setattr(acceptance, "GRACE", 20.0)
    started = time.monotonic()
    code, output, stopped = acceptance.run_attempt(
        [sys.executable, "-c", "import time; print('started', flush=True); time.sleep(120)"], dict(os.environ), 5)
    assert isinstance(stopped, acceptance.subprocess.TimeoutExpired)
    assert code not in (0, None) and "started" in output
    assert time.monotonic() - started < 60  # Stopped, not waited for.


class Wrapper:
    """subprocess.Popen of a wrapper command; communicate() follows the plan of the test."""

    pid = 4242

    def __init__(self, events, plan):
        self.events, self.plan = events, list(plan)  # What each communicate() raises or returns.

    def __call__(self, argv, **options):
        self.events.append(f"start_new_session={options.get('start_new_session')}")
        return self

    def communicate(self, timeout=None):
        self.events.append(f"communicate {timeout}")
        outcome = self.plan.pop(0)
        if isinstance(outcome, BaseException):
            raise outcome
        return outcome, None

    def terminate(self):
        self.events.append("terminate")

    def kill(self):
        self.events.append("kill")

    def poll(self):
        return -15


def test_a_termination_stops_the_wrapper_with_sigterm_before_any_kill(monkeypatch):
    events = []
    # The signal handler of the acceptance raises while it waits; then the wrapper ends within GRACE.
    monkeypatch.setattr(acceptance.subprocess, "Popen", Wrapper(events, [SystemExit(143), "partial output\n"]))
    monkeypatch.setattr(acceptance.os, "killpg", lambda pgid, number: events.append(f"killpg {number}"), raising=False)
    monkeypatch.setattr(acceptance, "ignore_hangup", lambda: events.append("ignore SIGHUP"))
    code, output, stopped = acceptance.run_attempt(["wrapper"], {}, 60)
    # Its own session, as under the DAG: a hangup or Ctrl+C of the terminal reaches only the acceptance.
    # The second SIGHUP of a hangup must not turn the stop into a kill.
    assert events == ["start_new_session=True", "communicate 60", "ignore SIGHUP", "terminate",
                      f"communicate {acceptance.GRACE}"]
    assert (code, output) == (-15, "partial output\n") and isinstance(stopped, SystemExit)


def test_what_a_wrapper_outlives_the_grace_with_is_killed_with_its_session(monkeypatch):
    events = []
    plan = [acceptance.subprocess.TimeoutExpired("wrapper", 60), acceptance.subprocess.TimeoutExpired("wrapper", 30),
            "output\n"]
    monkeypatch.setattr(acceptance.subprocess, "Popen", Wrapper(events, plan))
    monkeypatch.setattr(acceptance.os, "killpg", lambda pgid, number: events.append(f"killpg {pgid} {number}"),
                        raising=False)
    monkeypatch.setattr(acceptance.signal, "SIGKILL", getattr(signal, "SIGKILL", 9), raising=False)
    code, output, stopped = acceptance.run_attempt(["wrapper"], {}, 60)
    assert events[2:] == ["terminate", f"communicate {acceptance.GRACE}", f"killpg 4242 {acceptance.signal.SIGKILL}",
                          "kill", f"communicate {acceptance.GRACE}"]  # The stage command goes with it.
    assert isinstance(stopped, acceptance.subprocess.TimeoutExpired) and output == "output\n"


def test_without_sigterm_the_wrapper_is_ended_with_its_stage_command(monkeypatch):
    events = []
    monkeypatch.delattr(acceptance.os, "killpg", raising=False)  # Windows.
    monkeypatch.setattr(acceptance.subprocess, "Popen", Wrapper(events, [KeyboardInterrupt(), "output\n"]))
    monkeypatch.setattr(acceptance.subprocess, "run", lambda command, **options: events.append(" ".join(command)))
    acceptance.run_attempt(["wrapper"], {}, 60)
    # Ending only the wrapper would leave its stage command running, free to commit later.
    assert events[2:] == ["taskkill /PID 4242 /T /F", "kill", f"communicate {acceptance.GRACE}"]


def test_without_a_step_timeout_communicate_still_gets_a_finite_timeout(monkeypatch):
    events = []
    # communicate() without a timeout loses what it has read when a signal interrupts it; with one it does not.
    plan = [acceptance.subprocess.TimeoutExpired("wrapper", 3600), "all of the output\n"]
    monkeypatch.setattr(acceptance.subprocess, "Popen", Wrapper(events, plan))
    code, output, stopped = acceptance.run_attempt(["wrapper"], {}, None)
    assert events[1:] == ["communicate 3600.0", "communicate 3600.0"]
    assert (output, stopped) == ("all of the output\n", None)


@pytest.mark.parametrize("signal_raises", [SystemExit(143), KeyboardInterrupt()], ids=["SIGTERM", "Ctrl+C"])
def test_without_a_step_timeout_a_signal_still_stops_the_attempt(monkeypatch, signal_raises):
    events = []
    monkeypatch.setattr(acceptance.subprocess, "Popen", Wrapper(events, [signal_raises, "output so far\n"]))
    # Process groups also on Windows, so that the wrapper gets the same terminate() everywhere.
    monkeypatch.setattr(acceptance.os, "killpg", lambda pgid, number: events.append(f"killpg {number}"), raising=False)
    code, output, stopped = acceptance.run_attempt(["wrapper"], {}, None)
    # Only the step timeout waits again; a signal stops the wrapper, whose output is then collected.
    assert events[1:] == ["communicate 3600.0", "terminate", f"communicate {acceptance.GRACE}"]
    assert output == "output so far\n" and stopped is signal_raises


def test_a_signal_during_an_attempt_without_timeout_keeps_the_output_read_so_far():
    class Stop(Exception):
        """What the handler raises; not KeyboardInterrupt, which would end the whole test run if it escaped."""

    def handler(signum, frame):
        raise Stop

    previous = signal.signal(signal.SIGINT, handler)
    # The signal comes while the command sleeps, after its first line has reached the pipe.
    timer = threading.Timer(1.0, _thread.interrupt_main)
    timer.start()
    try:
        code, output, stopped = acceptance.run_attempt(
            [sys.executable, "-c", "import time; print('before', flush=True); time.sleep(3); print('after')"],
            dict(os.environ), None)
    finally:
        timer.cancel()
        signal.signal(signal.SIGINT, previous)
    assert isinstance(stopped, Stop)
    # POSIX stops the command with SIGTERM before its second line; Windows waits for it.
    assert output.startswith("before\n")


def test_after_the_first_stop_signal_a_hangup_is_ignored_but_sigterm_is_not(monkeypatch):
    monkeypatch.setattr(acceptance.signal, "SIGHUP", getattr(signal, "SIGHUP", 1), raising=False)
    installed = {}
    monkeypatch.setattr(acceptance.signal, "signal", lambda number, handler: installed.update({number: handler}))
    # A hangup reaches the acceptance twice; the second must not count as a second signal.
    with pytest.raises(SystemExit) as error:
        acceptance._terminate(acceptance.signal.SIGHUP, None)
    assert error.value.code == 128 + acceptance.signal.SIGHUP
    assert installed == {acceptance.signal.SIGHUP: signal.SIG_IGN}
    # SIGTERM keeps its handler: a second SIGTERM still cuts the stop short.
    with pytest.raises(SystemExit) as error:
        acceptance._terminate(signal.SIGTERM, None)
    assert error.value.code == 128 + signal.SIGTERM

    installed.clear()  # Ctrl+C: the same, with the usual KeyboardInterrupt.
    with pytest.raises(KeyboardInterrupt):
        acceptance._interrupt(signal.SIGINT, None)
    assert installed == {acceptance.signal.SIGHUP: signal.SIG_IGN}


class Leader:
    """The Popen of a command that leads its own session."""

    pid = 4242

    def __init__(self):
        self.returncode = None
        self.polls = 0

    def poll(self):
        self.polls += 1
        return self.returncode

    def wait(self, timeout=None):
        if self.returncode is None:
            self.returncode = -9
        return self.returncode

    def terminate(self):
        self.returncode = 1


class Group:
    """os.killpg of the session of a Leader; records the signals."""

    def __init__(self, probes_alive):
        self.probes_alive = probes_alive  # Probes that still find a process; None: it never ends by itself.
        self.signals = []

    def __call__(self, pgid, number):
        assert pgid == Leader.pid
        self.signals.append(number)
        if number == acceptance.signal.SIGKILL:
            self.probes_alive = 0
        elif number == 0:
            if self.probes_alive == 0:
                raise ProcessLookupError
            if self.probes_alive is not None:
                self.probes_alive -= 1


@pytest.fixture
def group(monkeypatch):
    """Process groups (also on Windows) and a clock that advances only when stop_session sleeps."""
    clock = SimpleNamespace(now=0.0)

    def sleep(seconds):
        clock.now += seconds

    monkeypatch.setattr(acceptance, "time", SimpleNamespace(monotonic=lambda: clock.now, sleep=sleep))
    monkeypatch.setattr(acceptance.signal, "SIGKILL", getattr(signal, "SIGKILL", 9), raising=False)

    def make(probes_alive):
        killpg = Group(probes_alive)
        monkeypatch.setattr(acceptance.os, "killpg", killpg, raising=False)
        return killpg

    return make


def test_a_stopped_session_gets_sigterm_and_time_to_end(group):
    killpg, leader = group(probes_alive=3), Leader()
    assert acceptance.stop_session(leader, grace=90) is True
    assert killpg.signals == [signal.SIGTERM, 0, 0, 0, 0]  # Probes until no process of the group is left.
    assert leader.polls == 4  # The command is reaped before every probe, or it would keep the group alive.


def test_what_outlives_the_grace_period_is_killed(group):
    killpg, leader = group(probes_alive=None), Leader()
    assert acceptance.stop_session(leader, grace=5) is False
    assert killpg.signals == [signal.SIGTERM, *[0] * 6, acceptance.signal.SIGKILL]
    assert leader.returncode == -9


def test_a_second_signal_while_waiting_kills_at_once(group, monkeypatch):
    killpg, leader = group(probes_alive=None), Leader()

    def interrupted(seconds):
        raise SystemExit(143)

    monkeypatch.setattr(acceptance.time, "sleep", interrupted)
    with pytest.raises(SystemExit):
        acceptance.stop_session(leader, grace=90)
    assert killpg.signals == [signal.SIGTERM, 0, acceptance.signal.SIGKILL]


def test_without_process_groups_only_the_command_is_ended(monkeypatch):
    monkeypatch.delattr(acceptance.os, "killpg", raising=False)
    leader = Leader()
    assert acceptance.stop_session(leader, grace=90) is True and leader.returncode == 1


@pytest.fixture
def airflow_engine(tmp_path, monkeypatch):
    scenario = acceptance.AirflowScenario("interrupt", tmp_path, mock=True)
    scenario._offsets = {}
    monkeypatch.setattr(scenario, "log_folder", lambda: tmp_path / "airflow_logs" / "dag_id=retail_batch_pipeline_dev")
    plan = SimpleNamespace(code=0, log="backfill output\n", states={1: "success", 2: "success", 3: "success"}, cli=[])

    def cli(label, *args, extra_env=None):
        plan.cli.append((label, args, extra_env))
        path = tmp_path / f"{label}.txt"
        path.write_text(plan.log, encoding="utf-8")
        return plan.code, path

    monkeypatch.setattr(scenario, "airflow", cli)
    monkeypatch.setattr(scenario, "require_idle", lambda: None)
    monkeypatch.setattr(scenario, "state", lambda batch: (plan.states[batch], f"backfill__x\t{plan.states[batch]}\n"))
    return scenario, plan


def test_airflow_engine_backfills_exact_utc_dates(airflow_engine, tmp_path):
    scenario, plan = airflow_engine
    scenario.run_batches(2, 3, "recovered", extra_env={"DATA_DIR": "/tmp/x"})
    label, args, extra_env = plan.cli[0]
    assert args[:3] == ("dags", "backfill", "retail_batch_pipeline_dev")
    assert args[args.index("--start-date") + 1] == "2025-01-21T00:00:00+00:00"
    assert args[args.index("--end-date") + 1] == "2025-02-10T00:00:00+00:00"
    assert "--reset-dagruns" in args and "--yes" in args and extra_env == {"DATA_DIR": "/tmp/x"}
    assert (tmp_path / "recovered.batch3.state.txt").read_text() == "backfill__x\tsuccess\n"


@pytest.mark.parametrize("code, state, failed, error", [
    (0, "success", False, None),
    (1, "failed", True, None),
    (1, "failed", False, "expected a successful run, but the backfill ended with exit code 1"),
    (0, "success", True, "expected a failed run, but the backfill ended with exit code 0"),
    (0, "running", False, "expected the Batch 2 DagRun in state success, found running"),
    (0, "0 DagRuns", False, "found 0 DagRuns"),
    (1, "success", True, "expected the Batch 2 DagRun in state failed"),
])
def test_airflow_engine_requires_exit_code_and_dagrun_state(airflow_engine, code, state, failed, error):
    scenario, plan = airflow_engine
    plan.code, plan.states[2] = code, state
    if error is None:
        scenario.run_batches(2, 2, "step", failed=failed)
    else:
        with pytest.raises(RuntimeError, match=error):
            scenario.run_batches(2, 2, "step", failed=failed)


def test_backfill_that_airflow_skipped_is_a_failure(airflow_engine):
    scenario, plan = airflow_engine
    plan.log = "ERROR - Backfill cannot be created for DagRun scheduled__2025-01-21 in 2025-01-21T00:00:00\n"
    with pytest.raises(RuntimeError, match="scheduler owns a running DagRun"):
        scenario.run_batches(2, 2, "step")


class Backfill:
    """subprocess.Popen of `airflow dags backfill`: wait() gives the exit code or raises what the test planned."""

    pid = 4242

    def __init__(self, outcome):
        self.outcome = outcome
        self.seen = {}
        self.returncode = None

    def __call__(self, command, **options):
        self.seen.update(command=command, **options)
        return self

    def wait(self, timeout=None):
        self.seen["timeout"] = timeout
        if isinstance(self.outcome, BaseException):
            raise self.outcome
        self.returncode = self.outcome
        return self.outcome


def test_backfills_run_with_one_scheduler_of_task_instances(tmp_path, monkeypatch):
    scenario = acceptance.AirflowScenario("rerun", tmp_path, mock=True)
    backfill = Backfill(0)
    monkeypatch.setattr(acceptance.subprocess, "Popen", backfill)
    code, path = scenario.airflow("step", "dags", "backfill", "retail_batch_pipeline_dev",
                                  extra_env={"FAIL_AT": "transform"})
    seen = backfill.seen
    assert code == 0 and seen["command"][1:] == ["-m", "airflow", "dags", "backfill", "retail_batch_pipeline_dev"]
    # Without it the mini scheduler of a task can raise try_number a second time (see BACKFILL_ENV).
    assert seen["env"]["AIRFLOW__SCHEDULER__SCHEDULE_AFTER_TASK_EXECUTION"] == "False"
    assert (seen["env"]["FAIL_AT"], seen["env"]["RETAIL_OPS_MOCK"]) == ("transform", "1")
    assert seen["start_new_session"] is True  # A stop then reaches every process the backfill forks.
    lines = path.read_text(encoding="utf-8").splitlines()
    assert lines[0] == ("$ AIRFLOW__SCHEDULER__SCHEDULE_AFTER_TASK_EXECUTION=False python -m airflow dags backfill "
                        "retail_batch_pipeline_dev")
    assert lines[-1] == "exit_code=0"


@pytest.fixture
def stoppable(tmp_path, monkeypatch):
    """An airflow engine with a step timeout; records how a backfill that is cut short is stopped."""
    scenario = acceptance.AirflowScenario("interrupt", tmp_path, mock=True, step_timeout=5.0)
    stops = []

    def stop_session(process, grace):
        stops.append(grace)
        process.returncode = -15
        return True

    monkeypatch.setattr(acceptance, "stop_session", stop_session)
    monkeypatch.setattr(scenario, "stop_grace", lambda: 90.0)
    scenario.left = {"running": [], "queued": []}  # The DagRuns that the stop leaves, by state.
    monkeypatch.setattr(scenario, "dagruns", lambda state=None, batch=None: scenario.left[state])
    return scenario, stops


def dagrun(run_id, run_type="backfill"):
    return SimpleNamespace(run_id=run_id, run_type=run_type)


def test_a_backfill_that_outlives_the_step_timeout_is_stopped(stoppable, tmp_path, monkeypatch):
    scenario, stops = stoppable
    backfill = Backfill(acceptance.subprocess.TimeoutExpired("airflow", 5.0))
    monkeypatch.setattr(acceptance.subprocess, "Popen", backfill)
    with pytest.raises(RuntimeError, match=r"did not finish within 5 s and was stopped\. See .*slow\.txt"):
        scenario.airflow("slow", "dags", "backfill")
    assert backfill.seen["timeout"] == 5.0 and stops == [90.0]
    text = (tmp_path / "slow.txt").read_text(encoding="utf-8")
    assert "stopping the backfill (--step-timeout of 5 s): SIGTERM to its process group\nexit_code=-15; " \
           "its processes ended\n" in text


def test_dagruns_that_a_stopped_backfill_left_running_are_named(stoppable, monkeypatch):
    scenario, _ = stoppable
    scenario.left["running"] = [dagrun("backfill__2025-01-21T00:00:00+00:00")]
    monkeypatch.setattr(acceptance.subprocess, "Popen", Backfill(acceptance.subprocess.TimeoutExpired("airflow", 5)))
    with pytest.raises(RuntimeError, match=r"backfill__2025-01-21T00:00:00\+00:00 are still marked running: mark them"):
        scenario.airflow("slow", "dags", "backfill")


def test_queued_dagruns_that_would_start_on_unpause_are_named(stoppable, monkeypatch):
    scenario, _ = stoppable
    # --reset-dagruns queued Batch 3 too, but the stopped backfill never started it. A run that the
    # scheduler created starts when the DAG is unpaused; a backfill run waits for the next backfill.
    scenario.left["queued"] = [dagrun("scheduled__2025-02-10T00:00:00+00:00", "scheduled"),
                               dagrun("backfill__2025-01-21T00:00:00+00:00")]
    monkeypatch.setattr(acceptance.subprocess, "Popen", Backfill(acceptance.subprocess.TimeoutExpired("airflow", 5)))
    with pytest.raises(RuntimeError) as error:
        scenario.airflow("slow", "dags", "backfill")
    assert "scheduled__2025-02-10T00:00:00+00:00 are queued and start as soon as the DAG is unpaused" in str(error.value)
    assert "backfill__2025-01-21" not in str(error.value)


def test_a_signal_stops_the_backfill_and_is_passed_on(stoppable, tmp_path, monkeypatch, capsys):
    scenario, stops = stoppable
    scenario.left["running"] = [dagrun("backfill__2025-01-21T00:00:00+00:00")]
    monkeypatch.setattr(acceptance.subprocess, "Popen", Backfill(SystemExit(143)))
    with pytest.raises(SystemExit) as error:
        scenario.airflow("terminated", "dags", "backfill")
    assert error.value.code == 143 and stops == [90.0]
    todo = "DagRun(s) backfill__2025-01-21T00:00:00+00:00 are still marked running"
    assert f"Step terminated was stopped. {todo}" in capsys.readouterr().err
    # Also where the operator finds it after a hangup, when nothing reaches the terminal any more.
    step = (tmp_path / "terminated.txt").read_text(encoding="utf-8")
    assert "stopping the backfill (SystemExit)" in step and todo in step
    assert scenario.facts["left_in_airflow"].startswith(todo)


def test_a_stop_message_that_cannot_reach_the_terminal_keeps_the_stop_reason(stoppable, monkeypatch):
    scenario, _ = stoppable
    scenario.left["running"] = [dagrun("backfill__2025-01-21T00:00:00+00:00")]
    monkeypatch.setattr(acceptance.subprocess, "Popen", Backfill(SystemExit(129)))

    class HungUp:
        def write(self, text):
            raise OSError(5, "Input/output error")

        def flush(self):
            raise OSError(5, "Input/output error")

    monkeypatch.setattr(acceptance.sys, "stderr", HungUp())
    with pytest.raises(SystemExit) as error:  # Not OSError: result.txt must name the hangup.
        scenario.airflow("hung_up", "dags", "backfill")
    assert error.value.code == 129 and "still marked running" in scenario.facts["left_in_airflow"]


@pytest.mark.parametrize("idle, was_active, events, paused_by_run", [
    (["a DagRun is running"], True, ["idle?"], False),  # Refused before the DAG is touched.
    ([None, None], True, ["idle?", "pause True", "idle?"], True),
    ([None, "a DagRun started meanwhile"], True, ["idle?", "pause True", "idle?", "pause False"], False),
    ([None], False, ["idle?", "pause True"], False),  # Already paused: nothing changed, nothing to report.
])
def test_airflow_engine_checks_for_running_dagruns_before_it_pauses(tmp_path, monkeypatch, idle, was_active,
                                                                    events, paused_by_run):
    pytest.importorskip("airflow")
    scenario = acceptance.AirflowScenario("rerun", tmp_path, mock=True)
    monkeypatch.setattr(acceptance.Scenario, "prepare", lambda self: None)
    monkeypatch.setattr(acceptance, "DAG_FILE", Path(__file__))
    seen, answers = [], iter(idle)

    def require_idle():
        seen.append("idle?")
        answer = next(answers)
        if answer:
            raise RuntimeError(answer)

    def pause(paused=True):
        seen.append(f"pause {paused}")
        return was_active

    monkeypatch.setattr(scenario, "require_idle", require_idle)
    monkeypatch.setattr(scenario, "pause", pause)
    if idle[-1]:
        with pytest.raises(RuntimeError, match=idle[-1]):
            scenario.prepare()
    else:
        scenario.prepare()
    assert seen == events
    assert ("dag_paused_by_this_run" in scenario.facts) is paused_by_run
    assert "SCHEDULE_AFTER_TASK_EXECUTION=False" in scenario.facts["backfill_environment"]


@contextmanager
def fake_database(rows):
    """connect() of a database whose every query returns the rows prepared by the test."""
    yield SimpleNamespace(execute=lambda query, params=None: SimpleNamespace(fetchall=lambda: list(rows),
                                                                             fetchone=lambda: rows[0]))


def test_recorded_attempts_are_saved_and_checked(tmp_path, monkeypatch):
    rows = [(41, "FAILED", "direct__x", "lock\ttimeout\nretry"), (42, "SUCCESS", "direct__x", "")]
    monkeypatch.setattr(acceptance, "connect", lambda: fake_database(rows))
    scenario = acceptance.DirectScenario("rerun", tmp_path, mock=False)
    # None: a retry that resolved a transient failure is accepted, and stays visible in the file.
    assert scenario.attempts("transform_attempts", 40, 2, "transform", None) == [
        ("FAILED", "lock\ttimeout\nretry"), ("SUCCESS", "")]
    assert (tmp_path / "transform_attempts.tsv").read_text(encoding="utf-8") == (
        "run_id\tstatus\ttriggered_by\tmessage\n41\tFAILED\tdirect__x\tlock timeout retry\n42\tSUCCESS\tdirect__x\t\n")
    scenario.attempts("transform_attempts", 40, 2, "transform", ["FAILED", "SUCCESS"])
    with pytest.raises(RuntimeError, match=r"expected attempts \['SUCCESS'\]"):
        scenario.attempts("transform_attempts", 40, 2, "transform", ["SUCCESS"])
    for unfinished in ([rows[0]], [rows[1], rows[0]], [rows[1], rows[1]], []):
        rows[:] = unfinished
        with pytest.raises(RuntimeError, match="expected one successful attempt"):
            scenario.attempts("transform_attempts", 40, 2, "transform", None)


def test_a_blocked_batch_has_only_refused_ingest_attempts(monkeypatch):
    recorded = [(3,)]
    monkeypatch.setattr(acceptance, "connect", lambda: fake_database(recorded))
    refused = [("FAILED", "Blocked: batch 2 is not complete (ingest=SUCCESS, transform=FAILED)")] * 3
    asked = []
    scenario = SimpleNamespace(attempts=lambda *args: asked.append(args) or refused,
                               blocked_reason=acceptance.DirectScenario.blocked_reason)
    acceptance.require_blocked(scenario, 10)
    assert asked == [("blocked_ingest_attempts", 10, 3, "ingest", ["FAILED"] * 3)]

    recorded[0] = (4,)  # Something besides the three refused attempts ran.
    with pytest.raises(RuntimeError, match="was not held back"):
        acceptance.require_blocked(scenario, 10)
    recorded[0] = (3,)
    refused = [refused[0], ("FAILED", "connection refused"), refused[0]]
    with pytest.raises(RuntimeError, match="was not held back"):
        acceptance.require_blocked(scenario, 10)


def test_the_airflow_engine_must_show_the_refusal_of_the_airflow_history_check(monkeypatch):
    monkeypatch.setattr(acceptance, "connect", lambda: fake_database([(3,)]))
    reason = acceptance.AirflowScenario.blocked_reason
    # The text comes from the DAG: the check on Airflow's history passes it to the wrapper.
    dag = (Path(__file__).resolve().parents[2] / "dags" / "retail_batch_pipeline.py").read_text(encoding="utf-8")
    assert f'--blocked "{reason.removeprefix("Blocked: ")}"' in dag
    refused = {"airflow": [("FAILED", reason)] * 3,
               "database": [("FAILED", "Blocked: batch 2 is not complete (ingest=SUCCESS, transform=FAILED)")] * 3}
    scenario = SimpleNamespace(attempts=lambda *args: refused["airflow"], blocked_reason=reason)
    acceptance.require_blocked(scenario, 10)
    # The database check is the second line of defence: here it would hide a broken first check.
    scenario.attempts = lambda *args: refused["database"]
    with pytest.raises(RuntimeError, match="was not held back with 'Blocked: the previous batch has no successful"):
        acceptance.require_blocked(scenario, 10)


def test_a_dagrun_that_the_dag_rejects_is_found_whatever_its_type(tmp_path, monkeypatch):
    start = {batch: datetime.fromisoformat(date) for batch, date in acceptance.BATCH_DATES.items()}
    # `airflow dags test` on the date of Batch 2, then a backfill of that date: the backfill reused
    # the run and recorded it as a backfill run, but its run id and data interval did not change.
    reused = SimpleNamespace(run_id="manual__2025-01-21T00:00:00+00:00", run_type="backfill",
                             execution_date=start[2], data_interval_start=start[1])
    runs = {"running": [], 1: [SimpleNamespace(run_id="backfill__2025-01-01T00:00:00+00:00", run_type="backfill",
                                               execution_date=start[1], data_interval_start=start[1])],
            2: [reused]}
    scenario = acceptance.AirflowScenario("rerun", tmp_path, mock=True)
    monkeypatch.setattr(scenario, "dagruns", lambda state=None, batch=None: runs[state] if state else runs.get(batch, []))
    with pytest.raises(RuntimeError, match=r"manual__2025-01-21T00:00:00\+00:00 .*reused them since.*Delete them"):
        scenario.require_idle()
    reused.data_interval_start = start[2]  # A run of Batch 2 itself.
    scenario.require_idle()


@pytest.mark.parametrize("run_type, advice", [
    ("scheduled", r"While the DAG is active, wait until they end"),
    # The scheduler never moves such a run on, and a new backfill takes it over instead of refusing it;
    # waiting is useless once its own backfill is gone.
    ("backfill", r"belong to an `airflow dags backfill`\. The scheduler never moves them on.*does not refuse "
                 r"them: it takes them over.*mark them failed"),
])
def test_a_running_dagrun_is_refused_with_the_advice_for_its_type(tmp_path, monkeypatch, run_type, advice):
    scenario = acceptance.AirflowScenario("rerun", tmp_path, mock=True)
    running = [SimpleNamespace(run_id=f"{run_type}__2025-01-21T00:00:00+00:00", run_type=run_type)]
    monkeypatch.setattr(scenario, "dagruns", lambda state=None, batch=None: running if state == "running" else [])
    with pytest.raises(RuntimeError, match=advice):
        scenario.require_idle()


def test_only_what_the_step_wrote_to_the_attempt_logs_is_kept(airflow_engine, tmp_path, monkeypatch):
    scenario, plan = airflow_engine
    if os.name == "nt":  # No Windows file name can hold the ':' of a run id; the selection logic is the same.
        for batch, date in list(acceptance.BATCH_DATES.items()):
            monkeypatch.setitem(acceptance.BATCH_DATES, batch, date.replace(":", "."))
    runs = [f"run_id=scheduled__{acceptance.BATCH_DATES[batch]}" for batch in (2, 3)]
    task, other = (scenario.log_folder() / run / "task_id=transform" for run in runs)
    for folder in (task, other):
        folder.mkdir(parents=True)
    # Before the step: attempt 1 of an earlier step, and attempt 2 of a DagRun that was deleted
    # since. Its successor has the same run id and starts at the same try number. Bytes, as
    # Airflow writes them on Linux.
    (task / "attempt=1.log").write_bytes(b"attempt 1 of an earlier step\n")
    (task / "attempt=2.log").write_bytes(f"attempt 2 of the deleted run: {acceptance.MARKER}\n".encode())
    (task / "attempt=3.log").write_bytes(b"attempt 3 of an earlier step, removed since by a log cleanup\n")

    def backfill(label, *args, extra_env=None):  # The step: Airflow appends to attempt 2, writes 3 anew and 10.
        with (task / "attempt=2.log").open("ab") as log:
            log.write(b"attempt 2: lock timeout\n")
        for number in (3, 10):
            (task / f"attempt={number}.log").write_bytes(f"attempt {number}: lock timeout\n".encode())
        (other / "attempt=1.log").write_bytes(b"another batch\n")
        path = tmp_path / f"{label}.txt"
        path.write_text("", encoding="utf-8")
        return 1, path

    monkeypatch.setattr(scenario, "airflow", backfill)
    plan.states[2] = "failed"
    evidence = tmp_path / "evidence"
    evidence.mkdir()
    scenario.evidence = evidence
    scenario.run_batches(2, 2, "failed_batch2", failed=True)  # Records the size of every attempt log first.

    logs = scenario.outputs("failed_batch2", 2, "transform")
    assert logs == ["attempt 2: lock timeout\n", "attempt 3: lock timeout\n", "attempt 10: lock timeout\n"]
    prefix = f"failed_batch2.{acceptance.safe_name(runs[0])}"
    assert sorted(path.name for path in evidence.iterdir() if path.name.startswith(prefix)) == [
        f"{prefix}.attempt=10.txt", f"{prefix}.attempt=2.txt", f"{prefix}.attempt=3.txt"]
    assert ":" not in prefix and "+" not in prefix
    # The cause in the text of the deleted run does not count for this step's attempts.
    with pytest.raises(RuntimeError, match="Attempt 1 failed for another reason"):
        acceptance.require_cause([("FAILED", "exit 1")] * 3, logs, lambda text: acceptance.MARKER in text, "the fault")


def test_the_reset_is_rehearsed_on_a_scratch_database_before_anything_is_dropped(tmp_path, monkeypatch):
    commands, failing = [], {}
    found = [None]  # The scratch database does not exist yet.

    def run(command, **options):
        commands.append(command)
        return SimpleNamespace(returncode=failing.get(command[0], 0),
                               stdout='pg_restore: error: could not execute query: ERROR:  must be able to '
                                      'SET ROLE "postgres"\nCommand was: ALTER SCHEMA dwh OWNER TO postgres;\n')

    monkeypatch.setattr(acceptance.subprocess, "run", run)
    monkeypatch.setattr(acceptance, "connect", lambda: fake_database(found))
    dump = tmp_path / "retail_dev.dump"
    acceptance.rehearse_restore(dump, "retail_dev")
    scratch = "retail_dev_reset_rehearsal"
    # The scratch database goes without --force first: that also ends autovacuum on it (DBRESET-9).
    assert commands == [["createdb", "-T", "template0", scratch],
                        ["pg_restore", "--exit-on-error", "--single-transaction", "-d", scratch, str(dump)],
                        ["dropdb", "--if-exists", scratch]]

    commands.clear()
    failing["pg_restore"] = 1  # An object of the database that the connecting role may not own.
    with pytest.raises(RuntimeError, match=r'nothing was dropped\. pg_restore: .*SET ROLE "postgres".*OWNER TO'):
        acceptance.rehearse_restore(dump, "retail_dev")
    assert [command[0] for command in commands] == ["createdb", "pg_restore", "dropdb"]

    commands.clear()
    found[0] = (1,)  # Left by an interrupted run: nothing is created or dropped.
    with pytest.raises(RuntimeError, match=f"remove it with: dropdb {scratch} \\(add --force while sessions"):
        acceptance.rehearse_restore(dump, "retail_dev")
    assert commands == []


def test_a_scratch_database_that_cannot_be_dropped_is_reported(tmp_path, monkeypatch, capsys):
    commands = []

    def run(command, **options):
        commands.append(command)
        return SimpleNamespace(returncode=1 if command[0] == "dropdb" else 0, stdout=f"{command[0]}: error\n")

    monkeypatch.setattr(acceptance.subprocess, "run", run)
    monkeypatch.setattr(acceptance, "connect", lambda: fake_database([None]))
    acceptance.rehearse_restore(tmp_path / "retail_dev.dump", "retail_dev")
    scratch = "retail_dev_reset_rehearsal"
    assert commands[2:] == [["dropdb", "--if-exists", scratch], ["dropdb", "--if-exists", "--force", scratch]]
    err = capsys.readouterr().err
    assert f"$ dropdb --if-exists --force {scratch}\ndropdb: error\nCould not drop {scratch}." in err


def test_the_test_trigger_stays_while_a_stage_command_may_still_commit(monkeypatch, capsys):
    events, connected = [], [["pid 77 (python, idle in transaction)"]]
    monkeypatch.setattr(acceptance, "install_fault", lambda: events.append("install"))
    monkeypatch.setattr(acceptance, "remove_fault", lambda: events.append("remove"))
    monkeypatch.setattr(acceptance, "wait_until_alone",
                        lambda timeout: events.append(f"wait {timeout:.0f}") or connected[0])
    facts = {}  # Those of the scenario: result.txt says whether the trigger is left, also after a hangup.
    cleanup = "DATASET=dev python -m retail.ops.acceptance cleanup"
    with pytest.raises(RuntimeError, match="cut short"):
        with acceptance.transform_fault(mock=False, facts=facts):
            assert facts["test_trigger"] == f"on retail_dev; once no stage command is connected, remove it with: {cleanup}"
            raise RuntimeError("step cut short")
    assert events == ["install", "wait 120"]
    err = capsys.readouterr().err
    # The cleanup must reach the database of this dataset, not the default one.
    assert "The test trigger stays" in err and f"remove it with: {cleanup}" in err
    assert facts["test_trigger"].endswith(cleanup)

    events.clear()
    connected[0] = []
    with pytest.raises(RuntimeError, match="failed"):
        with acceptance.transform_fault(mock=False, facts=facts):
            raise RuntimeError("step failed")
    assert events == ["install", "wait 120", "remove"] and facts["test_trigger"] == "removed"

    events.clear()
    with acceptance.transform_fault(mock=False) as env:
        assert env == {}
    assert events == ["install", "remove"]  # A step that ended normally waits for nothing.

    def unreachable(timeout):
        raise OSError("connection refused")

    monkeypatch.setenv("DATASET", "standard")
    monkeypatch.setattr(acceptance, "wait_until_alone", unreachable)
    with pytest.raises(RuntimeError, match="cut short"):  # The original error is kept.
        with acceptance.transform_fault(mock=False):
            raise RuntimeError("step cut short")
    err = capsys.readouterr().err
    assert "The test trigger on retail_standard could not be removed (OSError: connection refused)" in err
    assert "remove it with: DATASET=standard python -m retail.ops.acceptance cleanup" in err


@pytest.mark.parametrize("found, message", [(True, "Removed the test trigger from retail_standard."),
                                            (False, "Nothing to remove in retail_standard.")])
def test_cleanup_works_on_the_database_of_the_dataset(monkeypatch, capsys, found, message):
    monkeypatch.setenv("DATASET", "standard")
    monkeypatch.setattr(acceptance.signal, "signal", lambda *args: None)
    monkeypatch.setattr(acceptance, "remove_fault", lambda: found)
    assert acceptance.main(["cleanup"]) == 0
    assert capsys.readouterr().out == f"{message}\n"


def test_a_signal_that_the_caller_ignores_stays_ignored(monkeypatch):
    # Under nohup SIGHUP is ignored; the stage commands inherit that only if this module keeps it.
    monkeypatch.setattr(acceptance.signal, "SIGHUP", getattr(signal, "SIGHUP", 1), raising=False)
    installed = {}
    monkeypatch.setattr(acceptance.signal, "getsignal",
                        lambda number: signal.SIG_IGN if number == acceptance.signal.SIGHUP else signal.SIG_DFL)
    monkeypatch.setattr(acceptance.signal, "signal", lambda number, handler: installed.update({number: handler}))
    monkeypatch.setattr(acceptance, "remove_fault", lambda: False)
    acceptance.main(["cleanup"])
    assert installed == {signal.SIGTERM: acceptance._terminate, signal.SIGINT: acceptance._interrupt}


class InterruptScenario:
    """Records the steps of the interrupt flow; the engine and the database are not under test."""

    mock, database = True, "retail_dev"

    def __init__(self, evidence, events):
        self.evidence, self.events = evidence, events
        self.facts, self.recorded = {}, {}

    def record(self, result, error=None):
        self.events.append(f"record {result}")
        self.recorded = dict(self.facts)  # What result.txt would hold now.

    def run_batches(self, first, last, label, *, failed=False, extra_env=None):
        self.events.append(f"{label} {'failed' if failed else 'success'} {sorted(extra_env or {})}")

    def snapshot(self, label):
        path = self.evidence / f"{label}.txt"
        path.write_text("kpi|1\n", encoding="utf-8")
        return path

    def latest_run_id(self):
        return 5

    def outputs(self, label, batch, stage):
        return []

    def attempts(self, label, since, batch, stage, expected):
        self.events.append(f"attempts {label}")
        return [("FAILED", acceptance.MARKER)] * 3

    def status(self, label):
        pass

    def compare(self, before, after, name):
        self.events.append(f"compare {name}")


def test_interrupt_checks_rollback_gate_and_recovery_in_order(tmp_path, monkeypatch):
    events = []
    for name in ("require_clean_database", "reset_preflight", "database_oid", "rehearse_restore", "restore_initial",
                 "require_cause", "assert_transform_rolled_back", "require_blocked"):
        monkeypatch.setattr(acceptance, name, lambda *args, _name=name: events.append(_name))
    monkeypatch.setattr(acceptance.subprocess, "run", lambda command, **options: events.append(command[0]))
    scenario = InterruptScenario(tmp_path, events)
    acceptance.interrupt(scenario)
    assert events == [
        "require_clean_database", "reset_preflight", "database_oid", "pg_dump",
        "record RUNNING",  # The kept dump is named in result.txt before anything can be dropped.
        "rehearse_restore", "restore_initial",  # Nothing is dropped before the scratch rehearsal passed.
        "healthy_batches1_to_3 success []", "restore_initial",
        "interrupted_batch1 success []",
        "failed_batch2 failed ['FAIL_AT', 'FAIL_BATCH']", "attempts failed_transform_attempts", "require_cause",
        "assert_transform_rolled_back", "compare rollback.diff",
        "blocked_batch3 failed []", "require_blocked",
        "recovered_batch2 success []", "recovered_batch3 success []", "compare recovery.diff"]
    assert scenario.recorded["initial_dump"].endswith("retail_dev.dump")
    assert "initial_dump" not in scenario.facts  # Removed with the dump once the test has passed.


def test_in_team_mode_result_txt_says_whether_the_test_trigger_is_still_there(tmp_path, monkeypatch):
    # A process that is killed prints nothing: result.txt is what the operator goes by.
    events = []
    for name in ("require_clean_database", "reset_preflight", "database_oid", "rehearse_restore", "restore_initial",
                 "warehouse_fingerprints", "install_fault", "remove_fault", "require_cause",
                 "assert_transform_rolled_back", "require_blocked"):
        monkeypatch.setattr(acceptance, name, lambda *args, _name=name: events.append(_name))
    monkeypatch.setattr(acceptance.subprocess, "run", lambda command, **options: events.append(command[0]))
    scenario = InterruptScenario(tmp_path, events)
    scenario.mock = False
    triggers = []
    record = scenario.record
    scenario.record = lambda result, error=None: record(result, error) or triggers.append(
        (events[-2], scenario.recorded.get("test_trigger")))
    acceptance.interrupt(scenario)
    remove = f"on retail_dev; once no stage command is connected, remove it with: {acceptance.cleanup_command()}"
    assert triggers == [("pg_dump", None), ("install_fault", remove), ("remove_fault", "removed")]
    assert "test_trigger" not in scenario.facts


@pytest.mark.parametrize("failing, oid_after, changed", [
    ("pg_dump", 1, "no"), ("rehearse_restore", 1, "no"),  # Before the first reset: the database is as it was.
    # The reset stopped before its DROP DATABASE (a session came, the maintenance database refused it).
    ("restore_initial", 1, "no"),
    ("restore_initial", 2, "yes"), ("run_batches", 2, "yes"),  # Dropped and created again: only the dump leads back.
    ("run_batches", None, "unknown"),  # Dropped and not created again, or out of reach: assume the worst.
])
def test_a_failed_interrupt_says_whether_and_how_to_return_to_the_initial_database(tmp_path, monkeypatch, capsys,
                                                                                    failing, oid_after, changed):
    monkeypatch.setenv("RETAIL_MAINTENANCE_DB", "maintenance")
    folder = tmp_path / "retail-initial-x"
    monkeypatch.setattr(acceptance.tempfile, "mkdtemp", lambda prefix: folder.mkdir() or str(folder))
    events, oids = [], [1, oid_after]  # The OID of the dataset database at the start, then after the failure.

    def database_oid():
        oid = oids.pop(0)
        if oid is None:
            raise OSError('database "retail_dev" does not exist')
        return oid

    def step(name):
        def run(*args, **options):
            events.append(name)
            if name == failing:
                raise RuntimeError(f"{name} failed")
            if name == "pg_dump":
                command = args[0]
                Path(command[command.index("-f") + 1]).write_bytes(b"dump")
        return run

    for name in ("require_clean_database", "reset_preflight", "rehearse_restore", "restore_initial"):
        monkeypatch.setattr(acceptance, name, step(name))
    monkeypatch.setattr(acceptance, "database_oid", database_oid)
    monkeypatch.setattr(acceptance.subprocess, "run", step("pg_dump"))
    scenario = InterruptScenario(tmp_path, events)
    scenario.run_batches = step("run_batches")
    with pytest.raises(RuntimeError, match=f"{failing} failed"):
        acceptance.interrupt(scenario)
    err = capsys.readouterr().err
    dump = folder / "retail_dev.dump"
    facts = scenario.facts  # main() writes them to result.txt: the terminal may be gone.
    assert facts["database_changed"] == changed
    if changed == "no":
        assert not folder.exists() and err == "retail_dev was not changed.\n"
        assert "initial_dump" not in facts and "return_to_initial_state" not in facts
    else:
        # dropdb asks the maintenance database of pg_restore: when pg_restore cannot connect, nothing is dropped.
        command = f"dropdb --if-exists --maintenance-db=maintenance retail_dev && pg_restore --create -d maintenance {dump}"
        assert dump.is_file() and facts["initial_dump"] == str(dump)
        assert f"The dump of the initial database was kept: {dump}\n" in err
        assert f"return to the initial state with: {command}" in err and facts["return_to_initial_state"] == command


class Catalog:
    """A connection whose answers to the queries of reset_preflight the test prepares."""

    def __init__(self, owner=True, may_create=True, foreign=(), grants=(), tablespace=None, others=()):
        self.answers = [(acceptance.FOREIGN_SETTINGS, list(foreign)),
                        (acceptance.FOREIGN_GRANTS, list(grants)),
                        (acceptance.FOREIGN_TABLESPACE, [(tablespace,)] if tablespace else []),
                        (acceptance.OTHER_SESSIONS, list(others)),
                        ("r.rolcreatedb", [(owner, may_create)])]

    def execute(self, query, params=None):
        rows = next(rows for text, rows in self.answers if text in query)
        return SimpleNamespace(fetchall=lambda: rows, fetchone=lambda: rows[0] if rows else None)


@pytest.mark.parametrize("catalog, error", [
    ({}, None),
    ({"owner": False}, "must own the database and have CREATEDB"),
    ({"may_create": False}, "must own the database and have CREATEDB"),
    # pg_restore --create applies these only after the drop; an error there would leave the database half set up.
    ({"foreign": [("(every role)", "log_min_duration_statement=0"), ("retail_ro", "search_path=mart")]},
     r"cannot apply log_min_duration_statement=0 \(for \(every role\)\); search_path=mart \(for retail_ro\)\. "
     r"Nothing was changed"),
    # A grant through a grant option comes back only as its grantor (SET SESSION AUTHORIZATION), after the drop.
    ({"grants": [("retail_admin", "retail_ro", "CONNECT"), ("retail_admin", "retail_api", "CONNECT")]},
     r"CONNECT to retail_ro granted by retail_admin; CONNECT to retail_api granted by retail_admin\. "
     r"Nothing was changed\. Have the owner grant them instead"),
    ({"tablespace": "fast_disk"}, "lies in tablespace fast_disk, in which this role may not create a database"),
    ({"others": [(77, "psql", "idle")]}, "1 other session"),
])
def test_the_reset_preflight_refuses_what_would_stop_the_reset_after_the_drop(monkeypatch, catalog, error):
    @contextmanager
    def connect():
        yield Catalog(**catalog)

    monkeypatch.setattr(acceptance, "connect", connect)
    monkeypatch.setattr(acceptance, "require_matching_clients", lambda conn, tools: {"pg_dump": "16.4"})
    scenario = SimpleNamespace(database="retail_dev", facts={})
    if error is None:
        acceptance.reset_preflight(scenario)
        assert scenario.facts == {"pg_dump": "16.4"}
    else:
        with pytest.raises(RuntimeError, match=error):
            acceptance.reset_preflight(scenario)


class LoadedTables:
    """A connection on which every table exists and holds rows, the stage double's tables included."""

    def execute(self, query, params=None):
        exists_not = isinstance(query, str) and "IS NULL" in query  # to_regclass(...) IS NULL
        return SimpleNamespace(fetchone=lambda: (not exists_not,))


@pytest.mark.parametrize("mock, hints", [
    (True, ["empty it with: DATASET=standard python -m retail.ops.mock_stage reset --yes"]),
    (False, ["initialise retail_standard again with the team's init procedure",
             "go with: DATASET=standard python -m retail.ops.mock_stage reset --yes",
             "remove its tables with: DATASET=standard python -m retail.ops.mock_stage drop"]),
])
def test_a_loaded_database_is_refused_with_commands_for_its_dataset(monkeypatch, mock, hints):
    # Started as `DATASET=standard bash scripts/...`, the shell has no DATASET: a hint without it would
    # empty retail_dev instead.
    monkeypatch.setenv("DATASET", "standard")

    @contextmanager
    def connect():
        yield LoadedTables()

    monkeypatch.setattr(acceptance, "connect", connect)
    with pytest.raises(RuntimeError) as error:
        acceptance.require_clean_database(mock)
    assert "hold rows in retail_standard" in str(error.value)
    assert [hint for hint in hints if hint not in str(error.value)] == []

    @contextmanager
    def empty_database():
        yield SimpleNamespace(execute=lambda query, params=None: SimpleNamespace(fetchone=lambda: (True,)))

    monkeypatch.setattr(acceptance, "connect", empty_database)
    create = ("DATASET=standard python -m retail.ops.mock_stage init" if mock
              else "init commands of the team with DATASET=standard")
    with pytest.raises(RuntimeError, match=f"not found in retail_standard; create the tables with .*{create}"):
        acceptance.require_clean_database(mock)


def test_rollback_proof_compares_every_table_of_dwh_and_mart(tmp_path, monkeypatch):
    remaining = [(0,)]
    monkeypatch.setattr(acceptance, "connect", lambda: fake_database(remaining))
    after = {"text": "dwh.fact_sales|10|abc\n"}

    def fingerprints(scenario, label):
        path = tmp_path / f"{label}.txt"
        path.write_text(after["text"], encoding="utf-8")
        return path

    monkeypatch.setattr(acceptance, "warehouse_fingerprints", fingerprints)
    before = tmp_path / "before_failure_tables.txt"
    before.write_text("dwh.fact_sales|10|abc\n", encoding="utf-8")
    scenario = SimpleNamespace(mock=False, evidence=tmp_path)
    proof = tmp_path / "rollback.txt"

    acceptance.assert_transform_rolled_back(scenario, before)
    assert proof.read_text(encoding="utf-8").startswith("committed_batch2_transform_rows=0\n"
                                                        "dwh_and_mart_tables=IDENTICAL: ")
    after["text"] += "dwh.dim_customer|500|def\n"  # A dimension change committed on its own.
    with pytest.raises(ValueError, match="diverged"):
        acceptance.assert_transform_rolled_back(scenario, before)
    assert "dwh_and_mart_tables=DIVERGED: see rollback_tables.diff\n" in proof.read_text(encoding="utf-8")
    remaining[0] = (12,)
    with pytest.raises(RuntimeError, match="Found 12 committed Batch 2 transform rows"):
        acceptance.assert_transform_rolled_back(scenario, before)
    assert proof.read_text(encoding="utf-8") == "committed_batch2_transform_rows=12\n"


class RcaScenario:
    """Records what the rca flow asks of an engine; the engine itself is not under test."""

    mock = True
    dataset = "dev"

    def __init__(self, evidence, origin, done=True):
        self.evidence, self.origin, self.done = evidence, origin, done
        self.steps = []
        self.seen_by_ingest = None

    def batch_done(self, batch):
        return self.done

    def latest_run_id(self):
        return 7

    def run_batches(self, first, last, label, *, failed=False, extra_env=None):
        self.steps.append((first, last, label, failed, sorted(extra_env or {})))
        if label == "damaged_batch2":
            # The contract's DATA_DIR and the skeleton's DATA_ROOT must both lead to the damaged copy.
            assert extra_env["DATA_ROOT"] == extra_env["DATA_DIR"]
            copy = os.path.join(extra_env["DATA_DIR"], "dev", acceptance.DAMAGED_FILE)
            with open(copy, "rb") as stream:
                self.seen_by_ingest = hashlib.sha256(stream.read()).hexdigest()

    def outputs(self, label, batch, stage):
        return []

    def attempts(self, label, since, batch, stage, expected):
        assert (label, since, batch, stage, expected) == ("failed_ingest_attempts", 7, 2, "ingest", ["FAILED"] * 3)
        return [("FAILED", f"SHA-256 mismatch: got {self.seen_by_ingest}")] * 3

    def status(self, label):
        self.steps.append(label)


@pytest.fixture
def data(tmp_path, monkeypatch):
    origin = tmp_path / "data" / "dev"
    origin.mkdir(parents=True)
    content = bytes(range(256)) * 4
    (origin / acceptance.DAMAGED_FILE).write_bytes(content)
    manifest = {"sha256": {acceptance.DAMAGED_FILE: hashlib.sha256(content).hexdigest()}}
    (origin / "MANIFEST.json").write_text(json.dumps(manifest), encoding="utf-8")
    monkeypatch.setenv("DATA_DIR", str(tmp_path / "data"))
    evidence = tmp_path / "evidence"
    evidence.mkdir()
    return SimpleNamespace(origin=origin, evidence=evidence, content=content, expected=manifest["sha256"][acceptance.DAMAGED_FILE])


def test_rca_damages_only_a_copy_and_retests_from_the_real_folder(data):
    scenario = RcaScenario(data.evidence, data.origin)
    acceptance.rca(scenario)
    assert scenario.steps == [(2, 2, "damaged_batch2", True, ["DATA_DIR", "DATA_ROOT"]), "failure_pipeline_status",
                              (2, 2, "repaired_batch2", False, []), "repaired_pipeline_status"]
    assert (data.origin / acceptance.DAMAGED_FILE).read_bytes() == data.content  # The source is untouched.
    hashes = dict(line.split("=", 1) for line in (data.evidence / "hashes.txt").read_text().splitlines())
    assert hashes["expected"] == hashes["repaired"] == data.expected
    assert hashes["damaged"] == scenario.seen_by_ingest != data.expected


def test_rca_loads_batch_1_only_when_it_is_missing(data):
    scenario = RcaScenario(data.evidence, data.origin, done=False)
    acceptance.rca(scenario)
    assert scenario.steps[0] == (1, 1, "prerequisite_batch1", False, [])


def test_rca_rejects_failures_with_another_cause(data, monkeypatch):
    scenario = RcaScenario(data.evidence, data.origin)
    monkeypatch.setattr(scenario, "attempts", lambda *args: [("FAILED", "connection refused")] * 3)
    with pytest.raises(RuntimeError, match="another reason than the damaged pos_batch_02.csv.gz"):
        acceptance.rca(scenario)
    assert all(step != (2, 2, "repaired_batch2", False, []) for step in scenario.steps)


def test_rca_refuses_a_source_that_already_differs_from_the_manifest(data):
    (data.origin / acceptance.DAMAGED_FILE).write_bytes(b"changed")
    scenario = RcaScenario(data.evidence, data.origin)
    with pytest.raises(RuntimeError, match="does not match its Manifest"):
        acceptance.rca(scenario)
    assert scenario.steps == []


@pytest.fixture
def cli(tmp_path, monkeypatch):
    monkeypatch.chdir(tmp_path)
    monkeypatch.setattr(acceptance.signal, "signal", lambda *args: None)
    for engine in acceptance.ENGINES.values():  # No database, no Airflow metadata database.
        monkeypatch.setattr(engine, "prepare", lambda self: None)
    ran = []
    monkeypatch.setitem(acceptance.RUNNERS, "rerun", lambda scenario: ran.append(scenario))
    return tmp_path, ran


def result_of(folder):
    return dict(line.split("=", 1) for line in (folder / acceptance.MARK).read_text(encoding="utf-8").splitlines())


def test_result_file_names_engine_mode_and_dataset(cli):
    root, ran = cli
    assert acceptance.main(["rerun", "--engine", "direct", "--mock"]) == 0
    folder = root / "docs" / "evidence" / "rerun" / "direct-mock" / "dev"
    result = result_of(folder)
    assert (result["result"], result["scenario"], result["engine"], result["mode"]) == ("PASSED", "rerun", "direct", "mock")
    assert (result["dataset"], result["database"]) == ("dev", "retail_dev")
    assert isinstance(ran[0], acceptance.DirectScenario) and ran[0].step_timeout == 7200.0
    assert ran[0].env["RETAIL_OPS_MOCK"] == "1"

    acceptance.main(["rerun", "--step-timeout", "0"])
    assert isinstance(ran[1], acceptance.AirflowScenario) and ran[1].step_timeout is None
    assert ran[1].env["RETAIL_OPS_MOCK"] == "0"
    assert result_of(root / "docs" / "evidence" / "rerun" / "airflow-team" / "dev")["result"] == "PASSED"


def test_failed_scenario_is_marked_failed(cli, monkeypatch):
    root, _ = cli

    def broken(scenario):
        (scenario.evidence / "partial.txt").write_text("half", encoding="utf-8")
        raise RuntimeError("Step rerun_batch2:\nexpected a successful run")

    monkeypatch.setitem(acceptance.RUNNERS, "rerun", broken)
    with pytest.raises(RuntimeError):
        acceptance.main(["rerun", "--engine", "direct", "--mock"])
    folder = root / "docs" / "evidence" / "rerun" / "direct-mock" / "dev"
    result = result_of(folder)
    assert result["result"] == "FAILED"
    assert result["error"] == "RuntimeError: Step rerun_batch2: expected a successful run"

    monkeypatch.setitem(acceptance.RUNNERS, "rerun", lambda scenario: None)
    acceptance.main(["rerun", "--engine", "direct", "--mock"])  # The next run removes the partial evidence.
    assert not (folder / "partial.txt").exists() and result_of(folder)["result"] == "PASSED"


def test_fault_environment_of_the_caller_does_not_leak_into_a_scenario(tmp_path, monkeypatch):
    monkeypatch.setenv("FAIL_AT", "transform")
    monkeypatch.setenv("RETAIL_OPS_MOCK", "1")
    scenario = acceptance.DirectScenario("rerun", tmp_path, mock=False)
    assert "FAIL_AT" not in scenario.env and scenario.env["RETAIL_OPS_MOCK"] == "0"
    assert scenario.env["DATASET"] == "dev"
