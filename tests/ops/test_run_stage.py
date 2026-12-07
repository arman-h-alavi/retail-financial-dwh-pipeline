import io
import json
import signal
import sys
import time
from contextlib import contextmanager
from types import SimpleNamespace

import psycopg
import pytest

from retail.ops import run_stage

SIGTERM = int(signal.SIGTERM)


class Committed(list):
    """Committed transactions, each a list of (query, params)."""

    def __init__(self):
        super().__init__()
        self.failures = []  # Raised, in order, by the next connection attempts.
        self.latest = []  # (stage, status) rows returned for the previous batch.


@pytest.fixture
def transactions(monkeypatch):
    committed = Committed()

    @contextmanager
    def connect():
        if committed.failures:
            raise committed.failures.pop(0)
        calls = []

        class Cursor:
            rowcount = 1

            def fetchone(self):
                return (123,)

            def fetchall(self):
                return list(committed.latest)

        class Connection:
            def execute(self, query, params):
                calls.append((query, params))
                return Cursor()

        yield Connection()
        committed.append(calls)

    monkeypatch.setattr(run_stage, "connect", connect)
    monkeypatch.setattr(run_stage, "interruption", run_stage.Interruption())
    monkeypatch.setattr(run_stage, "WRITE_DELAY", 0)
    monkeypatch.setenv("RETAIL_TRIGGERED_BY", "scheduled__2025-01-21")
    monkeypatch.setenv("DATASET", "dev")
    return committed


def python(code):
    return [sys.executable, "-c", code]


def touch(path):
    return python(f"open({str(path)!r}, 'w').close()")


def test_success_uses_last_line_and_elapsed_time(transactions):
    payload = json.dumps({"stage": "validate", "dataset": "dev", "batch_id": 2,
                          "status": "SUCCESS", "rows_in": 10, "rows_valid": 7,
                          "rows_rejected": 2, "rows_duplicate": 1, "duration_s": 999})
    code = f"import time; time.sleep(0.05); print('prior log'); print({payload!r})"
    assert run_stage.run("validate", 2, python(code)) == 0
    insert, update = transactions
    assert "'RUNNING'" in insert[0][0]
    assert insert[0][1] == (2, "validate", "scheduled__2025-01-21")
    status, duration, *tail = update[0][1]
    assert status == "SUCCESS"
    assert 0.05 <= duration < 999
    assert tail == [10, 7, 2, 1, None, 123]


def test_failure_commits_after_running_and_preserves_exit_code(transactions):
    payload = json.dumps({"status": "FAILED", "rows_in": 3, "message": "controlled failure"})
    command = python(f"import sys; print({payload!r}); sys.exit(7)")
    assert run_stage.run("transform", 2, command, python("raise SystemExit(99)")) == 7
    assert len(transactions) == 2
    status, _, rows_in, valid, rejected, duplicate, message, run_id = transactions[1][0][1]
    assert (status, rows_in, valid, rejected, duplicate, run_id) == ("FAILED", 3, None, None, None, 123)
    assert message == "controlled failure | Command exited with code 7"


@pytest.mark.parametrize("output", ["print('plain text')", "print('[]')", "pass"])
def test_missing_or_invalid_summary_does_not_change_exit_code(transactions, output):
    assert run_stage.run("ingest", 1, python(output)) == 0
    status, _, *params = transactions[1][0][1]
    assert status == "SUCCESS"
    assert params[:4] == [None, None, None, None]
    assert "invalid JSON" in params[4]


def test_blank_lines_after_the_summary_are_ignored(transactions):
    code = "print('{\"rows_in\": 5, \"rows_valid\": 5}'); print(); print('   ')"
    assert run_stage.run("ingest", 1, python(code)) == 0
    status, _, rows_in, rows_valid, _, _, message, _ = transactions[1][0][1]
    assert (status, rows_in, rows_valid, message) == ("SUCCESS", 5, 5, None)


def test_crash_without_summary_keeps_the_stderr_tail(transactions):
    code = ("import sys; print('partial output'); "
            "sys.stderr.write('Traceback (most recent call last):\\nValueError: SHA-256 mismatch\\n'); sys.exit(3)")
    assert run_stage.run("ingest", 2, python(code)) == 3
    status, _, *counts, message, _ = transactions[1][0][1]
    assert status == "FAILED" and counts == [None] * 4
    assert message == ("Missing or invalid JSON summary on the last stdout line | Command exited with code 3 | "
                       "stderr: Traceback (most recent call last): / ValueError: SHA-256 mismatch")


def test_summary_message_is_preferred_over_stderr(transactions):
    payload = json.dumps({"status": "FAILED", "message": "controlled failure"})
    code = f"import sys; sys.stderr.write('noise\\n'); print({payload!r}); sys.exit(1)"
    assert run_stage.run("validate", 2, python(code)) == 1
    assert transactions[1][0][1][6] == "controlled failure | Command exited with code 1"


def test_follow_up_failure_uses_primary_counts_and_one_row(transactions):
    assert run_stage.run("transform", 3, python("print('{\"rows_in\": 4, \"rows_valid\": 4}')"),
                         python("print('{\"message\": \"mart failure\"}'); raise SystemExit(5)")) == 5
    assert len(transactions) == 2
    status, _, rows_in, rows_valid, _, _, message, _ = transactions[1][0][1]
    assert (status, rows_in, rows_valid) == ("FAILED", 4, 4)
    assert message == "Follow-up: mart failure | Follow-up: Command exited with code 5"


def test_follow_up_runs_only_after_a_successful_command(transactions, tmp_path):
    marker = tmp_path / "follow-up-ran"
    assert run_stage.run("transform", 1, python("print('{}')"), touch(marker)) == 0
    assert marker.exists()
    marker.unlink()
    assert run_stage.run("transform", 1, python("raise SystemExit(4)"), touch(marker)) == 4
    assert not marker.exists()


def test_missing_command_is_recorded_as_failed(transactions, tmp_path):
    assert run_stage.run("ingest", 2, [str(tmp_path / "missing")]) == 127
    status, *_, message, _ = transactions[1][0][1]
    assert status == "FAILED" and message.startswith("Cannot start the command")


def test_failed_summary_with_exit_code_zero_fails_closed(transactions, tmp_path):
    marker = tmp_path / "follow-up-ran"
    payload = json.dumps({"status": "FAILED", "message": "net_sales diff=120", "rows_in": 2})
    assert run_stage.run("transform", 2, python(f"print({payload!r})"), touch(marker)) == 1
    assert not marker.exists()
    status, _, rows_in, *_, message, _ = transactions[1][0][1]
    assert (status, rows_in) == ("FAILED", 2)
    assert message == ("net_sales diff=120 | "
                       "Summary status FAILED contradicts exit code 0; the attempt is treated as failed")


def test_failed_follow_up_summary_with_exit_code_zero_fails_closed(transactions):
    assert run_stage.run("transform", 2, python("print('{\"rows_in\": 2}')"),
                         python("print('{\"status\": \"failed\"}')")) == 1
    status, _, rows_in, *_, message, _ = transactions[1][0][1]
    assert (status, rows_in) == ("FAILED", 2)
    assert message.startswith("Follow-up: Summary status FAILED contradicts exit code 0")


def test_summary_that_disagrees_with_the_attempt_is_noted(transactions):
    payload = json.dumps({"status": "SUCCESS", "batch_id": 3, "dataset": "standard",
                          "rows_in": "2", "rows_valid": 2.0, "rows_rejected": -1, "rows_duplicate": None})
    assert run_stage.run("validate", 2, python(f"print({payload!r})")) == 0
    status, _, *counts, message, _ = transactions[1][0][1]
    assert status == "SUCCESS" and counts == [None] * 4
    assert message == ("Summary batch_id 3 differs from --batch 2 | "
                       "Summary dataset standard differs from DATASET dev | "
                       "Ignored counts that are not non-negative integers: rows_in, rows_valid, rows_rejected")


def test_new_attempt_closes_rows_left_running(transactions):
    assert run_stage.run("transform", 2, python("print('{}')")) == 0
    _, (query, (note, batch, stage, run_id)) = transactions[0]
    assert "status = 'FAILED'" in query and "status = 'RUNNING'" in query and "run_id < %s" in query
    assert (batch, stage, run_id) == (2, "transform", 123)
    assert note == f"{run_stage.ORPHANED}; closed by run_id 123"


COMPLETE = [(stage, "SUCCESS") for stage in run_stage.STAGES]


def test_previous_batch_gate_lets_a_complete_batch_through(transactions, tmp_path):
    marker = tmp_path / "command-ran"
    transactions.latest = COMPLETE
    assert run_stage.run("ingest", 2, touch(marker), require_previous=True) == 0
    assert marker.exists()
    _, gate, final = transactions  # RUNNING row, gate query, final status.
    query, params = gate[0]
    assert "DISTINCT ON (stage)" in query and "started_at DESC, run_id DESC" in query
    assert params == (1,)
    assert final[0][1][0] == "SUCCESS"


@pytest.mark.parametrize("latest, listing", [
    ([], "ingest=PENDING, validate=PENDING, transform=PENDING, reconcile=PENDING"),
    ([("ingest", "SUCCESS"), ("validate", "SUCCESS"), ("transform", "FAILED")],
     "ingest=SUCCESS, validate=SUCCESS, transform=FAILED, reconcile=PENDING"),
    (COMPLETE[:3] + [("reconcile", "RUNNING")],
     "ingest=SUCCESS, validate=SUCCESS, transform=SUCCESS, reconcile=RUNNING"),
])
def test_previous_batch_gate_blocks_and_records_the_attempt(transactions, tmp_path, latest, listing):
    marker = tmp_path / "command-ran"
    transactions.latest = latest
    code = run_stage.run("ingest", 3, touch(marker), touch(marker), require_previous=True)
    assert code == run_stage.BLOCKED_CODE
    assert not marker.exists()
    assert "'RUNNING'" in transactions[0][0][0]
    status, _, *counts, message, run_id = transactions[2][0][1]
    assert (status, counts, run_id) == ("FAILED", [None] * 4, 123)
    assert message == f"Blocked: batch 2 is not complete ({listing})"


def test_first_batch_has_no_previous_batch_to_wait_for(transactions, tmp_path):
    marker = tmp_path / "command-ran"
    assert run_stage.run("ingest", 1, touch(marker), require_previous=True) == 0
    assert marker.exists()
    assert len(transactions) == 2  # No gate query.


def test_caller_can_record_a_blocked_attempt(transactions):
    code = run_stage.run("ingest", 2, [], blocked="the previous batch has no successful DagRun in Airflow")
    assert code == run_stage.BLOCKED_CODE
    assert len(transactions) == 2
    status, *_, message, _ = transactions[1][0][1]
    assert (status, message) == ("FAILED", "Blocked: the previous batch has no successful DagRun in Airflow")


def test_signal_stops_the_command_and_skips_the_follow_up(transactions, monkeypatch, tmp_path):
    emit = run_stage._emit

    def interrupt_when_ready(stream, text):
        emit(stream, text)
        if text.strip() == "ready":
            run_stage.interruption(SIGTERM)

    monkeypatch.setattr(run_stage, "_emit", interrupt_when_ready)
    marker = tmp_path / "follow-up-ran"
    started = time.monotonic()
    code = run_stage.run("transform", 2, python("import time; print('ready', flush=True); time.sleep(120)"),
                         touch(marker))
    assert code == 128 + SIGTERM
    assert time.monotonic() - started < 60
    assert not marker.exists()
    status, _, *counts, message, _ = transactions[1][0][1]
    assert status == "FAILED" and counts == [None] * 4
    assert message == f"Interrupted by signal {SIGTERM}"


def test_signal_before_the_command_prevents_it(transactions, tmp_path):
    marker = tmp_path / "command-ran"
    run_stage.interruption(SIGTERM)
    assert run_stage.run("ingest", 1, touch(marker)) == 128 + SIGTERM
    assert not marker.exists()
    status, *_, message, _ = transactions[1][0][1]
    assert status == "FAILED"
    assert message == f"Interrupted by signal {SIGTERM} before the command started"


def test_signal_after_the_command_only_skips_the_follow_up(transactions, monkeypatch, tmp_path):
    execute = run_stage._execute

    def interrupted_afterwards(command):
        result = execute(command)
        run_stage.interruption(SIGTERM)
        return result

    monkeypatch.setattr(run_stage, "_execute", interrupted_afterwards)
    marker = tmp_path / "follow-up-ran"
    assert run_stage.run("transform", 3, python("print('{\"rows_in\": 4}')"), touch(marker)) == 128 + SIGTERM
    assert not marker.exists()
    status, _, rows_in, *_, message, _ = transactions[1][0][1]
    assert (status, rows_in) == ("FAILED", 4)
    assert message == f"Follow-up: Interrupted by signal {SIGTERM} before the command started"


def test_command_that_ignores_the_signal_is_killed(monkeypatch):
    class Stubborn:
        def __init__(self):
            self.calls = []

        def poll(self):
            return None

        def terminate(self):
            self.calls.append("terminate")

        def kill(self):
            self.calls.append("kill")

    monkeypatch.setattr(run_stage, "KILL_AFTER", 0.05)
    handler = run_stage.Interruption()
    process = Stubborn()
    handler.watch(process)
    handler(SIGTERM)
    deadline = time.monotonic() + 10
    while process.calls != ["terminate", "kill"] and time.monotonic() < deadline:
        time.sleep(0.01)
    assert process.calls == ["terminate", "kill"]
    assert handler.signum == SIGTERM


def test_signal_killed_command_maps_to_shell_exit_code(transactions, monkeypatch):
    monkeypatch.setattr(run_stage, "_execute",
                        lambda command: run_stage.Result(-9, notes=["Command was killed by signal 9"]))
    assert run_stage.run("transform", 2, ["unused"]) == 137
    status, *_, message, _ = transactions[1][0][1]
    assert (status, message) == ("FAILED", "Command was killed by signal 9")


def test_final_status_write_is_retried(transactions, monkeypatch):
    execute = run_stage._execute

    def lose_connection_afterwards(command):
        transactions.failures.append(psycopg.OperationalError("server closed the connection unexpectedly"))
        return execute(command)

    monkeypatch.setattr(run_stage, "_execute", lose_connection_afterwards)
    assert run_stage.run("validate", 1, python("print('{\"rows_in\": 1}')")) == 0
    assert len(transactions) == 2
    assert transactions[1][0][1][0] == "SUCCESS"


def test_lost_final_status_write_is_not_reported_as_success(transactions, monkeypatch):
    execute = run_stage._execute

    def lose_database_afterwards(command):
        transactions.failures.extend(psycopg.OperationalError("connection refused")
                                     for _ in range(run_stage.WRITE_ATTEMPTS))
        return execute(command)

    monkeypatch.setattr(run_stage, "_execute", lose_database_afterwards)
    with pytest.raises(psycopg.OperationalError):
        run_stage.run("validate", 1, python("print('{}')"))
    assert len(transactions) == 1  # Only the RUNNING row; the next attempt closes it.


def test_unexpected_wrapper_error_is_recorded_before_it_propagates(transactions, monkeypatch):
    def broken(command):
        raise RuntimeError("boom")

    monkeypatch.setattr(run_stage, "_execute", broken)
    with pytest.raises(RuntimeError):
        run_stage.run("ingest", 1, ["unused"])
    status, *_, message, _ = transactions[1][0][1]
    assert status == "FAILED" and "boom" in message


def test_unwritable_log_stream_does_not_raise():
    raw = io.BytesIO()
    stream = io.TextIOWrapper(raw, encoding="ascii", newline="\n")
    run_stage._emit(stream, "خطا\n")
    assert raw.getvalue() == b"\\u062e\\u0637\\u0627\n"
    stream.close()
    run_stage._emit(stream, "ignored")


@pytest.fixture
def handlers(monkeypatch):
    """Signal handlers that main() installed, as they were when the command started."""
    installed, at_start = {}, {}
    monkeypatch.setattr(run_stage.signal, "signal", lambda signum, handler: installed.update({signum: handler}))
    return SimpleNamespace(installed=installed, at_start=at_start)


@pytest.fixture
def cli(monkeypatch, handlers):
    seen = []

    def run(*args, **options):
        handlers.at_start.update(handlers.installed)
        seen.append((args, options))
        return 0

    monkeypatch.setattr(run_stage, "run", run)
    return seen


def test_cli_installs_the_signal_handlers_before_the_command_starts(cli, handlers):
    # Airflow stops a task with SIGTERM; without the handler the attempt would stay RUNNING.
    assert run_stage.main(["--stage", "ingest", "--batch", "1", "--", "true"]) == 0
    assert handlers.at_start == {run_stage.signal.SIGTERM: run_stage.interruption,
                                 run_stage.signal.SIGINT: run_stage.interruption}


def test_cli_splits_the_command_at_the_separator(cli):
    argv = ["--stage", "transform", "--batch", "2", "--then", "python -m retail.mart refresh",
            "--", "python", "-m", "retail.dwh", "load", "--batch", "2"]
    assert run_stage.main(argv) == 0
    assert cli == [(("transform", 2, ["python", "-m", "retail.dwh", "load", "--batch", "2"],
                     ["python", "-m", "retail.mart", "refresh"]),
                    {"require_previous": False, "blocked": None})]


def test_cli_passes_the_order_gates(cli):
    assert run_stage.main(["--stage", "ingest", "--batch", "2", "--require-previous-batch", "--", "true"]) == 0
    assert run_stage.main(["--stage", "ingest", "--batch", "2", "--blocked", "no successful DagRun"]) == 0
    assert cli == [(("ingest", 2, ["true"], None), {"require_previous": True, "blocked": None}),
                   (("ingest", 2, [], None), {"require_previous": False, "blocked": "no successful DagRun"})]


@pytest.mark.parametrize("argv", [
    ["--stage", "ingest", "--batch", "1"],
    ["--stage", "ingest", "--batch", "1", "--"],
    ["--stage", "ingest", "--batch", "4", "--", "true"],
    ["--stage", "load", "--batch", "1", "--", "true"],
    ["--stage", "ingest", "--batch", "1", "--then", "", "--", "true"],
    ["--stage", "ingest", "--batch", "1", "--then", "'unbalanced", "--", "true"],
    ["--stage", "ingest", "--batch", "1", "true"],
    ["--stage", "ingest", "--batch", "2", "--blocked", " "],
    ["--stage", "ingest", "--batch", "2", "--blocked", "reason", "--", "true"],
    ["--stage", "transform", "--batch", "2", "--blocked", "reason", "--then", "true"],
])
def test_cli_rejects_incomplete_invocations(argv, monkeypatch):
    monkeypatch.setattr(run_stage, "run", lambda *args, **options: pytest.fail("the command must not run"))
    with pytest.raises(SystemExit) as error:
        run_stage.main(argv)
    assert error.value.code == 2


@pytest.mark.parametrize("windows, expected", [(True, [sys.executable, "-m", "retail.dwh", "load"]),
                                               (False, ["python", "-m", "retail.dwh", "load"])])
def test_python_runs_with_this_interpreter_on_windows_only(monkeypatch, windows, expected):
    monkeypatch.setattr(run_stage, "WINDOWS", windows)
    assert run_stage._resolve(["python", "-m", "retail.dwh", "load"]) == expected


def test_only_a_leading_bare_python_is_replaced(monkeypatch):
    monkeypatch.setattr(run_stage, "WINDOWS", True)
    for command in (["bash", "-c", "python -V"], ["pythonw", "-V"], ["/usr/bin/python3", "-V"], []):
        assert run_stage._resolve(command) == command
    for name in ("python3", "Python.EXE", "python3.exe"):
        assert run_stage._resolve([name, "-V"]) == [sys.executable, "-V"]


def test_command_and_follow_up_start_with_the_resolved_interpreter(transactions, monkeypatch):
    monkeypatch.setattr(run_stage, "WINDOWS", True)
    started = []
    popen = run_stage.subprocess.Popen

    def recording(command, **options):
        started.append(command[0])
        return popen(command, **options)

    monkeypatch.setattr(run_stage.subprocess, "Popen", recording)
    assert run_stage.run("transform", 1, ["python", "-c", "print('{}')"], ["python", "-c", "print('{}')"]) == 0
    assert started == [sys.executable, sys.executable]
