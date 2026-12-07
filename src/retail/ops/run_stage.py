"""Run an ETL command and record one committed ops row per attempt.

The attempt is committed as RUNNING before the command starts and is finalised in a
separate transaction afterwards, so a command that fails or rolls back still leaves a
FAILED row. The exit code of the command decides the status and is returned unchanged.

Two options guard the batch order. Both record the refused attempt as FAILED with a message
that starts with "Blocked:" and exit with code 3 without running anything:

    --require-previous-batch   every stage of the previous batch must have ended in SUCCESS
    --blocked REASON           the caller already knows that the attempt must not run
"""

import argparse
import json
import os
import shlex
import signal
import subprocess
import sys
import threading
import time
from collections import deque
from dataclasses import dataclass, field

import psycopg

from retail.ops.common_api import connect, dataset

STAGES = ("ingest", "validate", "transform", "reconcile")
COUNTS = ("rows_in", "rows_valid", "rows_rejected", "rows_duplicate")
KILL_AFTER = 10.0  # Seconds a command gets to stop after a termination signal.
STDERR_TAIL = 5  # Last stderr lines kept as the reason of a failure that has no summary message.
LINE_LIMIT = 300
MESSAGE_LIMIT = 4000
WRITE_ATTEMPTS = 3
WRITE_DELAY = 2.0
BLOCKED_CODE = 3  # Exit code of an attempt that an ordering gate refused.
NO_SUMMARY = "Missing or invalid JSON summary on the last stdout line"
ORPHANED = "No final status was recorded for this attempt (worker killed or status write lost)"
WINDOWS = os.name == "nt"
PYTHON_NAMES = {"python", "python3", "python.exe", "python3.exe"}


@dataclass
class Result:
    code: int
    summary: dict = field(default_factory=dict)
    notes: list[str] = field(default_factory=list)


class Interruption:
    """Signal handler that remembers the signal and stops the running command.

    It never raises: a signal that arrives while a status row is being written must not
    abort that transaction. The main flow checks ``signum`` between its steps instead.
    """

    def __init__(self):
        self.signum = None
        self._process = None

    def __call__(self, signum, _frame=None):
        if self.signum is None:
            self.signum = signum
        self._stop()

    def watch(self, process):
        self._process = process
        if self.signum is not None:
            self._stop()

    def release(self):
        self._process = None

    def _stop(self):
        process = self._process
        if process is None or process.poll() is not None:
            return
        process.terminate()
        timer = threading.Timer(KILL_AFTER, _kill, [process])
        timer.daemon = True
        timer.start()


def _kill(process):
    if process.poll() is None:
        process.kill()


interruption = Interruption()


def _emit(stream, text: str) -> None:
    """Pass output through. A logging problem must never change the recorded status."""
    try:
        try:
            stream.write(text)
        except UnicodeEncodeError:
            encoding = stream.encoding or "ascii"
            stream.write(text.encode(encoding, "backslashreplace").decode(encoding))
        stream.flush()
    except (OSError, ValueError):
        pass


def _drain(stream, tail: deque) -> None:
    if hasattr(signal, "pthread_sigmask"):
        # Termination signals belong to the main thread, which owns the handler.
        signal.pthread_sigmask(signal.SIG_BLOCK, {signal.SIGTERM, signal.SIGINT})
    try:
        for line in stream:
            _emit(sys.stderr, line)
            if line.strip():
                tail.append(line.strip()[:LINE_LIMIT])
    except (OSError, ValueError):
        pass


def _resolve(command: list[str]) -> list[str]:
    """On Windows, run a leading ``python`` with the interpreter that runs this wrapper.

    Without a shell, Windows looks a bare ``python`` up in the folder of the running program
    before PATH; for a virtual environment that is the base installation, which lacks the
    project's packages. On Linux the command stays as it is: there the image and PATH decide.
    """
    if WINDOWS and command and command[0].lower() in PYTHON_NAMES:
        return [sys.executable, *command[1:]]
    return command


def _summary(line: str) -> dict | None:
    try:
        value = json.loads(line)
    except ValueError:
        return None
    return value if isinstance(value, dict) else None


def _execute(command: list[str]) -> Result:
    if interruption.signum is not None:
        return Result(128 + interruption.signum,
                      notes=[f"Interrupted by signal {interruption.signum} before the command started"])
    try:
        process = subprocess.Popen(_resolve(command), stdout=subprocess.PIPE, stderr=subprocess.PIPE,
                                   encoding="utf-8", errors="replace")
    except FileNotFoundError as exc:
        return Result(127, notes=[f"Cannot start the command: {exc}"])
    except OSError as exc:
        return Result(126, notes=[f"Cannot start the command: {exc}"])

    tail = deque(maxlen=STDERR_TAIL)
    reader = threading.Thread(target=_drain, args=(process.stderr, tail), daemon=True)
    reader.start()
    interruption.watch(process)
    last_line = ""
    try:
        for line in process.stdout:
            _emit(sys.stdout, line)
            if line.strip():
                last_line = line
        code = process.wait()
    except BaseException:
        _kill(process)
        process.wait()
        raise
    finally:
        interruption.release()
    process.stdout.close()
    reader.join(timeout=5)  # A grandchild may keep stderr open; do not wait for it forever.
    if not reader.is_alive():
        process.stderr.close()

    if interruption.signum is not None:
        return Result(128 + interruption.signum, notes=[f"Interrupted by signal {interruption.signum}"])

    summary = _summary(last_line)
    reason = summary.get("message") if summary is not None else None
    if isinstance(reason, str) and reason.strip():
        notes = [reason.strip()]
    else:
        reason = None
        notes = [NO_SUMMARY] if summary is None else []
    if code != 0:
        notes.append(f"Command was killed by signal {-code}" if code < 0 else f"Command exited with code {code}")
        if reason is None and tail:
            notes.append("stderr: " + " / ".join(tail))
    return Result(code, summary or {}, notes)


def _count(summary: dict, key: str) -> int | None:
    value = summary.get(key)
    if type(value) is int and 0 <= value < 2**63:
        return value
    return None


def _cross_check(result: Result, batch: int | None) -> None:
    """Note where the summary disagrees with the attempt.

    The exit code decides the status, with one exception that fails closed: a command that
    reports FAILED but exits 0 is recorded and returned as failed, so that the next stage
    never runs on a result its own producer rejected.
    """
    status = result.summary.get("status")
    if isinstance(status, str) and status.upper() == "FAILED" and result.code == 0:
        result.code = 1
        result.notes.append("Summary status FAILED contradicts exit code 0; the attempt is treated as failed")
    elif isinstance(status, str) and status.upper() == "SUCCESS" and result.code != 0:
        result.notes.append("Summary status SUCCESS contradicts the exit code")
    reported = result.summary.get("batch_id")
    if batch is not None and type(reported) is int and reported != batch:
        result.notes.append(f"Summary batch_id {reported} differs from --batch {batch}")
    reported = result.summary.get("dataset")
    if isinstance(reported, str) and reported.lower() != dataset().lower():
        result.notes.append(f"Summary dataset {reported} differs from DATASET {dataset()}")


def _open(stage: str, batch: int, triggered_by: str) -> int:
    with connect() as conn:
        run_id = conn.execute(
            """INSERT INTO ops.pipeline_run (batch_id, stage, status, started_at, triggered_by)
               VALUES (%s, %s, 'RUNNING', clock_timestamp(), %s) RETURNING run_id""",
            (batch, stage, triggered_by),
        ).fetchone()[0]
        # A worker that was killed never reaches its final UPDATE. Close such rows now, so that
        # only the newest attempt of a batch and stage can be RUNNING. Their end time is unknown.
        conn.execute(
            """UPDATE ops.pipeline_run
               SET status = 'FAILED', message = concat_ws(' | ', message, %s::text)
               WHERE batch_id = %s AND stage = %s AND status = 'RUNNING' AND run_id < %s""",
            (f"{ORPHANED}; closed by run_id {run_id}", batch, stage, run_id),
        )
    return run_id


def _close(run_id: int, status: str, duration: float, counts: list, message: str | None) -> None:
    for attempt in range(1, WRITE_ATTEMPTS + 1):
        try:
            with connect() as conn:
                updated = conn.execute(
                    """UPDATE ops.pipeline_run
                       SET status = %s, finished_at = clock_timestamp(), duration_s = %s,
                           rows_in = %s, rows_valid = %s, rows_rejected = %s, rows_duplicate = %s,
                           message = %s
                       WHERE run_id = %s""",
                    (status, round(duration, 6), *counts, message, run_id),
                ).rowcount
            break
        except psycopg.OperationalError as exc:
            if attempt == WRITE_ATTEMPTS:
                raise
            _emit(sys.stderr, f"run_stage: the final status write failed ({exc}); retrying\n")
            time.sleep(WRITE_DELAY)
    if updated != 1:
        _emit(sys.stderr, f"run_stage: run_id {run_id} no longer exists; status {status} was not recorded\n")


def incomplete(batch: int) -> str | None:
    """Say what keeps a batch from being complete, judged by the latest attempt of each stage."""
    with connect() as conn:
        latest = dict(conn.execute(
            """SELECT DISTINCT ON (stage) stage, status FROM ops.pipeline_run
               WHERE batch_id = %s ORDER BY stage, started_at DESC, run_id DESC""",
            (batch,),
        ).fetchall())
    states = {stage: latest.get(stage, "PENDING") for stage in STAGES}
    if all(status == "SUCCESS" for status in states.values()):
        return None
    listing = ", ".join(f"{stage}={status}" for stage, status in states.items())
    return f"batch {batch} is not complete ({listing})"


def _attempt(command: list[str], follow_up: list[str] | None, batch: int) -> tuple[Result, Result, list[str]]:
    """Run the command and its follow-up. Returns the primary result, the deciding result and the notes."""
    primary = _execute(command)
    _cross_check(primary, batch)
    ignored = [key for key in COUNTS
               if primary.summary.get(key) is not None and _count(primary.summary, key) is None]
    if ignored:
        primary.notes.append("Ignored counts that are not non-negative integers: " + ", ".join(ignored))
    result = primary
    notes = list(primary.notes)
    if primary.code == 0 and follow_up:
        result = _execute(follow_up)
        _cross_check(result, None)
        notes += [f"Follow-up: {note}" for note in result.notes]
    return primary, result, notes


def run(stage: str, batch: int, command: list[str], follow_up: list[str] | None = None, *,
        require_previous: bool = False, blocked: str | None = None) -> int:
    triggered_by = os.getenv("RETAIL_TRIGGERED_BY") or "manual"
    started = time.monotonic()
    run_id = _open(stage, batch, triggered_by)
    try:
        if blocked is None and require_previous and batch > 1:
            # Asked of the dataset database itself: Airflow may remember successful DagRuns
            # of a database that has been restored or recreated since.
            blocked = incomplete(batch - 1)
        if blocked is None:
            primary, result, notes = _attempt(command, follow_up, batch)
        else:
            primary = result = Result(BLOCKED_CODE)
            notes = [f"Blocked: {blocked}"]
    except BaseException as exc:
        try:
            _close(run_id, "FAILED", time.monotonic() - started, [None] * len(COUNTS),
                   f"run_stage stopped unexpectedly: {exc!r}"[:MESSAGE_LIMIT])
        except Exception as close_error:
            _emit(sys.stderr, f"run_stage: could not record the failure of run_id {run_id}: {close_error}\n")
        raise

    counts = [_count(primary.summary, key) for key in COUNTS]
    status = "SUCCESS" if result.code == 0 else "FAILED"
    message = " | ".join(notes).replace("\x00", "")[:MESSAGE_LIMIT] or None
    _close(run_id, status, time.monotonic() - started, counts, message)
    if message:
        _emit(sys.stderr, f"{stage} batch {batch}: {message}\n")
    return result.code if result.code >= 0 else 128 - result.code


def main(argv: list[str] | None = None) -> int:
    argv = sys.argv[1:] if argv is None else list(argv)
    command = []
    if "--" in argv:
        split = argv.index("--")
        argv, command = argv[:split], argv[split + 1:]
    parser = argparse.ArgumentParser(
        prog="python -m retail.ops.run_stage", description=__doc__.splitlines()[0],
        usage="%(prog)s --stage STAGE --batch {1,2,3} [--require-previous-batch] [--then 'COMMAND'] "
              "-- COMMAND [ARG ...]\n       %(prog)s --stage STAGE --batch {1,2,3} --blocked REASON",
    )
    parser.add_argument("--stage", choices=STAGES, required=True)
    parser.add_argument("--batch", type=int, choices=(1, 2, 3), required=True)
    parser.add_argument("--then", help="Shell-quoted follow-up command, run without a shell after a successful command")
    parser.add_argument("--require-previous-batch", action="store_true",
                        help="Refuse to run unless every stage of the previous batch last ended in SUCCESS")
    parser.add_argument("--blocked", metavar="REASON",
                        help="Record a refused attempt with this reason; no command is run")
    args = parser.parse_args(argv)
    if args.blocked is not None:
        if command or args.then is not None:
            parser.error("--blocked records a refused attempt and takes no command")
        if not args.blocked.strip():
            parser.error("--blocked requires a reason")
    elif not command:
        parser.error("provide the command after --")
    try:
        follow_up = shlex.split(args.then) if args.then is not None else None
    except ValueError as exc:
        parser.error(f"--then: {exc}")
    if follow_up == []:
        parser.error("--then requires a command")
    signal.signal(signal.SIGTERM, interruption)
    signal.signal(signal.SIGINT, interruption)
    return run(args.stage, args.batch, command, follow_up,
               require_previous=args.require_previous_batch, blocked=args.blocked)


if __name__ == "__main__":
    sys.exit(main())
