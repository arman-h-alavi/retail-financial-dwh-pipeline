"""Run the acceptance scenarios of the retail pipeline and keep their evidence.

Scenarios
    rerun      run Batch 2 again; the KPI snapshot must not change (acceptance test 3)
    interrupt  fail the transform of Batch 2 inside its transaction; nothing may stay
               committed, Batch 3 must be held back meanwhile, and after recovery the KPIs
               must equal a healthy run (acceptance test 6)
    rca        give the ingest of Batch 2 a damaged file; the cause must be visible in every
               attempt, and the repaired batch must succeed
    cleanup    remove the fault trigger that a killed interrupt run may have left behind in
               the database of DATASET

Engines
    airflow    every step is one `airflow dags backfill`. Needs Airflow 2.10 on Linux with
               its metadata database. The DAG is paused first and stays paused, so this
               proves the DAG, the backfill and Airflow's retries, not the scheduler.
    direct     the same wrapper commands in the same order, with the database check of the
               ordering gate and the same number of attempts, started by this module. It
               proves the wrapper, that check and the stage commands, nothing of Airflow.

Run it from the repository root. Evidence goes to docs/evidence/<topic>/<engine>-<mode>/<dataset>.
"""

import argparse
import hashlib
import json
import os
import platform
import re
import shlex
import shutil
import signal
import subprocess
import sys
import tempfile
import time
import uuid
from contextlib import contextmanager
from datetime import datetime, timezone
from pathlib import Path

from psycopg import sql

from retail.ops.common_api import connect, data_dir, dataset, db_name
from retail.ops.mock_stage import MARKER
from retail.ops.pgtools import client_version, drop_database, require_matching_clients
from retail.ops.run_stage import incomplete
from retail.ops.snapshot import KPI_FILE, compare, kpis, save, table_fingerprints

STAGES = ("ingest", "validate", "transform", "reconcile")
BATCH_DATES = {1: "2025-01-01T00:00:00+00:00", 2: "2025-01-21T00:00:00+00:00", 3: "2025-02-10T00:00:00+00:00"}
RETRIES = 2  # The retries of the DAG tasks; tests/ops/test_dag.py keeps both in step.
STAGE_ENV = ("DATASET", "BATCH_ID", "RETAIL_TRIGGERED_BY")  # What a DAG task passes to its command.
DAG_FILE = Path("dags/retail_batch_pipeline.py")
COMMANDS = {
    "ingest": ["python", "-m", "retail.ingest", "load"],
    "validate": ["python", "-m", "retail.ingest", "validate"],
    "transform": ["python", "-m", "retail.dwh", "load"],
    "reconcile": ["python", "-m", "retail.recon", "run"],
}
FOLLOW_UPS = {"transform": "python -m retail.mart refresh"}
MOCK_FOLLOW_UPS = {"transform": "python -m retail.ops.mock_stage mart"}
FOLDERS = {"rerun": "rerun", "interrupt": "backfill", "rca": "rca"}
DAMAGED_FILE = "pos_batch_02.csv.gz"
FAULT = "p3_test_interrupt"  # Trigger on dwh.fact_sales and function in schema ops.
MARK = "result.txt"  # Present in every evidence folder this module owns.
GRACE = 30.0  # Seconds a stopped wrapper gets to end its command (run_stage.KILL_AFTER) and record the attempt.
SESSION_WAIT = 120.0  # Seconds a failed interrupt step waits for stage commands to leave the database.
# Sessions on the current database besides this one: every one of them makes DROP DATABASE fail.
# Left out: autovacuum (no usesysid; DROP DATABASE ends it) and parallel workers, whose leader is
# listed. backend_type is NULL for sessions of roles this role may not inspect (the API role, for
# one), and those stay in; so do walsenders and background workers.
OTHER_SESSIONS = """
    SELECT pid, coalesce(nullif(application_name, ''), '-'), coalesce(state, '-') FROM pg_stat_activity
    WHERE datname = current_database() AND pid <> pg_backend_pid() AND usesysid IS NOT NULL
      AND backend_type IS DISTINCT FROM 'parallel worker'
"""
# Settings of the current database that pg_restore --create applies only after DROP DATABASE, and
# that the connecting role cannot apply again: those of other roles in this database, and
# parameters that need a privilege it lacks (superuser parameters, custom placeholders). The
# rehearsal in a scratch database does not see them. Empty for a superuser. A setting is stored
# under the canonical name of its parameter, which is mixed case for some (TimeZone, DateStyle).
FOREIGN_SETTINGS = """
    SELECT coalesce(r.rolname, '(every role)'), c.setting
    FROM pg_db_role_setting AS s
    JOIN pg_database AS d ON d.oid = s.setdatabase AND d.datname = current_database()
    LEFT JOIN pg_roles AS r ON r.oid = s.setrole
    CROSS JOIN LATERAL unnest(s.setconfig) AS c(setting)
    LEFT JOIN pg_settings AS p ON lower(p.name) = lower(split_part(c.setting, '=', 1))
    WHERE NOT (SELECT rolsuper FROM pg_roles WHERE rolname = current_user)
      AND (s.setrole NOT IN (0, (SELECT oid FROM pg_roles WHERE rolname = current_user))
           OR (p.context IS DISTINCT FROM 'user' AND NOT has_parameter_privilege(split_part(c.setting, '=', 1), 'SET')))
    ORDER BY 1, 2
"""
# A tablespace other than pg_default in which the role may not create the database again.
FOREIGN_TABLESPACE = """
    SELECT t.spcname FROM pg_database AS d JOIN pg_tablespace AS t ON t.oid = d.dattablespace
    WHERE d.datname = current_database() AND t.spcname <> 'pg_default'
      AND NOT has_tablespace_privilege(t.oid, 'CREATE')
"""
# Privileges on the current database that a role other than the owner granted, through a grant
# option. pg_restore --create puts them back only after DROP DATABASE, as their grantor (SET
# SESSION AUTHORIZATION), which needs a superuser. A grant by the owner, by a member of the owner
# role or by a superuser is recorded with the owner as grantor. Empty for a superuser.
FOREIGN_GRANTS = """
    SELECT DISTINCT a.grantor::regrole::text, coalesce(nullif(a.grantee::regrole::text, '-'), 'PUBLIC'),
           a.privilege_type
    FROM pg_database AS d CROSS JOIN LATERAL aclexplode(d.datacl) AS a
    WHERE d.datname = current_database() AND a.grantor <> d.datdba
      AND NOT (SELECT rolsuper FROM pg_roles WHERE rolname = current_user)
    ORDER BY 1, 2, 3
"""
BACKFILL_RUN = "backfill"  # DagRunType.BACKFILL_JOB: the scheduler never moves such a DagRun on.
# Environment of every `airflow dags backfill`. By default two writers schedule a downstream
# task there: the backfill loop and the "mini scheduler" in the supervisor of the upstream
# task. When they overlap, try_number rises twice and the task gets one attempt less than
# retries + 1, which the scenarios count. This leaves the backfill loop as the only writer.
BACKFILL_ENV = {"AIRFLOW__SCHEDULER__SCHEDULE_AFTER_TASK_EXECUTION": "False"}


def utc_now() -> str:
    return datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


def safe_name(text: str) -> str:
    """File name part that is valid on every platform; Airflow run ids contain ':' and '+'."""
    return re.sub(r"[^A-Za-z0-9._=-]+", "_", text)


def one_line(text: str) -> str:
    return " ".join(str(text).split())


def warn(text: str) -> None:
    """Tell the operator on stderr; whatever they must do is also kept in result.txt.

    After a terminal hangup every write to the terminal fails (EIO). That must not replace the
    error that stopped the scenario, which result.txt records.
    """
    try:
        print(text, file=sys.stderr, flush=True)
    except (OSError, ValueError):  # A hung-up terminal, or a closed stream.
        pass


def ignore_hangup() -> None:
    """From the first stop on, a hangup is no reason to stop harder.

    A terminal hangup delivers SIGHUP twice: the shell passes it on, and the kernel sends it again
    when the shell exits. Taken as a second signal, the second one would kill at once what the
    first one asked to end in order. SIGTERM and Ctrl+C still cut a stop short. What this module
    starts from then on inherits the ignored SIGHUP.
    """
    number = getattr(signal, "SIGHUP", None)  # Windows has none.
    if number is not None:
        try:
            signal.signal(number, signal.SIG_IGN)
        except ValueError:  # Not the main thread: its signal handlers are not ours to change.
            pass


def stage_argv(stage: str, batch: int, mock: bool) -> list[str]:
    """The wrapper command of one stage, word for word as the DAG task runs it."""
    argv = ["python", "-m", "retail.ops.run_stage", "--stage", stage, "--batch", str(batch)]
    if stage == "ingest":
        argv.append("--require-previous-batch")
    follow_up = (MOCK_FOLLOW_UPS if mock else FOLLOW_UPS).get(stage)
    if follow_up:
        argv += ["--then", follow_up]
    command = ["python", "-m", "retail.ops.mock_stage", stage] if mock else [*COMMANDS[stage], "--batch", str(batch)]
    return [*argv, "--", *command]


def runnable(argv: list[str]) -> list[str]:
    """The same command with every ``python`` replaced by the interpreter that runs this module.

    In the DAG, bash finds ``python`` on PATH. Without a shell that lookup is not reliable:
    Windows searches the folder of the running program first, which for a virtual environment
    is the base installation without the project's packages, and some Linux systems only
    have ``python3``.
    """
    def resolved(words: list[str]) -> list[str]:
        return [sys.executable, *words[1:]] if words[:1] == ["python"] else words

    split = argv.index("--")
    head, command = resolved(argv[:split]), resolved(argv[split + 1:])
    if "--then" in head:
        position = head.index("--then") + 1
        head[position] = shlex.join(resolved(shlex.split(head[position])))
    return [*head, "--", *command]


def run_attempt(argv: list[str], env: dict, timeout: float | None) -> tuple[int, str, BaseException | None]:
    """Run one wrapper command of the direct engine to its end.

    Returns the exit code, the output and what cut the attempt short, if anything: the
    --step-timeout or a signal to this process. The wrapper runs in a session of its own, as
    under the DAG, so that a hangup or Ctrl+C of the terminal reaches only this process. The
    wrapper is then stopped with SIGTERM, so that it stops its command and records the attempt
    as FAILED. Its session is killed when that takes longer than GRACE, or at once when a second
    SIGTERM or Ctrl+C arrives meanwhile; a hangup is ignored from the first stop on. Windows has
    no SIGTERM: the wrapper and the command it started are ended at once there, and the row
    stays RUNNING until the next attempt of that batch and stage closes it.
    """
    process = subprocess.Popen(argv, env=env, stdout=subprocess.PIPE, stderr=subprocess.STDOUT,
                               encoding="utf-8", errors="replace", start_new_session=True)
    stopped = None
    try:
        output = collect(process, timeout)
    except BaseException as exc:
        stopped = exc
        ignore_hangup()
        if hasattr(os, "killpg"):
            process.terminate()
        else:
            kill_tree(process)
        try:
            output, _ = process.communicate(timeout=GRACE)
        except BaseException:  # Still running after the grace period, or a second SIGTERM or Ctrl+C.
            kill_tree(process)
            try:
                output, _ = process.communicate(timeout=GRACE)
            except subprocess.TimeoutExpired:  # A process it started still holds the output pipe.
                output = "(the output of this attempt could not be collected)\n"
    return process.poll(), output, stopped


def collect(process: subprocess.Popen, timeout: float | None) -> str:
    """The output of a command once it has ended.

    Always with a timeout: without one, communicate() reads the pipe in one call and drops what it
    has read when a signal interrupts it. With one, a later call continues with the same output.
    """
    while True:
        try:
            return process.communicate(timeout=timeout if timeout is not None else 3600.0)[0]
        except subprocess.TimeoutExpired:
            if timeout is not None:
                raise


def kill_tree(process: subprocess.Popen) -> None:
    """Kill a command that runs in a session of its own, with what it started (on Windows: its process tree)."""
    if hasattr(os, "killpg"):
        try:
            os.killpg(process.pid, signal.SIGKILL)  # The command leads its session, so its pid is the group id.
        except (ProcessLookupError, PermissionError):
            pass
    else:
        # The handle that Popen holds keeps the pid from being reused until the process is waited for.
        subprocess.run(["taskkill", "/PID", str(process.pid), "/T", "/F"],
                       stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL, check=False)
    process.kill()


def stop_session(process: subprocess.Popen, grace: float) -> bool:
    """Stop a command that runs in a session of its own, together with what it started there.

    SIGTERM goes to its whole process group, so that every process in it can end the way it
    is built to; whatever is left after ``grace`` seconds, or at a second SIGTERM or Ctrl+C, is
    killed. Returns whether the group ended in time. Windows has no process groups: only the
    command itself is ended there.
    """
    if not hasattr(os, "killpg"):
        process.terminate()
        process.wait()
        return True

    def send(number: int) -> bool:
        try:
            os.killpg(process.pid, number)  # The command leads its session, so its pid is the group id.
        except ProcessLookupError:
            return False
        return True

    send(signal.SIGTERM)
    deadline = time.monotonic() + grace
    try:
        while True:
            process.poll()  # Reaps the command once it ends: unreaped, it would keep the group alive.
            if not send(0):
                return True
            if time.monotonic() >= deadline:
                break
            time.sleep(1)
    except BaseException:  # A second SIGTERM or Ctrl+C: do not wait any longer.
        send(signal.SIGKILL)
        process.wait()
        raise
    send(signal.SIGKILL)
    process.wait()
    return False


def claim(evidence: Path) -> None:
    """Empty the evidence folder of an earlier run, so that old and new files never mix."""
    evidence.mkdir(parents=True, exist_ok=True)
    files = [path for path in evidence.iterdir() if path.is_file()]
    if files and not (evidence / MARK).is_file():
        raise RuntimeError(f"{evidence} holds files this tool did not write (it has no {MARK}); "
                           "empty it or choose another --evidence folder")
    for path in files:
        path.unlink()


class Scenario:
    """State and checks shared by both engines."""

    engine = ""
    blocked_reason = "Blocked:"  # How the ordering gate of this engine refuses Batch 3 while Batch 2 is incomplete.

    def __init__(self, name: str, evidence: Path, mock: bool, step_timeout: float | None = None):
        self.name = name
        self.dataset = dataset()
        self.database = db_name()
        self.dag = f"retail_batch_pipeline_{self.dataset}"
        self.evidence = evidence
        self.mock = mock
        self.step_timeout = step_timeout
        self.env = dict(os.environ, RETAIL_OPS_MOCK="1" if mock else "0", DATASET=self.dataset,
                        PYTHONIOENCODING="utf-8")
        for key in ("FAIL_AT", "FAIL_BATCH", "RETAIL_OPS_FAIL_ONCE", "RETAIL_OPS_FAULT_ID"):
            self.env.pop(key, None)
        self.facts = {"scenario": name, "engine": self.engine, "mode": "mock" if mock else "team",
                      "dataset": self.dataset, "database": self.database, "started_at_utc": utc_now(),
                      "platform": platform.system(), "python": platform.python_version()}

    def record(self, result: str, error: BaseException | None = None) -> None:
        facts = {"result": result, **self.facts}
        if result != "RUNNING":
            facts["finished_at_utc"] = utc_now()
        if error is not None:
            facts["error"] = one_line(f"{type(error).__name__}: {error}")
        save(self.evidence / MARK, "".join(f"{key}={value}\n" for key, value in facts.items()))

    def prepare(self) -> None:
        self.facts["psql"] = client_version("psql")
        if not self.mock and not KPI_FILE.is_file():
            raise RuntimeError(f"{KPI_FILE} (owned by Person 4) was not found; run from the repository root")
        with connect() as conn:
            self.facts["server_version"] = conn.execute("SHOW server_version").fetchone()[0]

    # Engine-specific parts.

    def run_batches(self, first: int, last: int, label: str, *, failed: bool = False, extra_env=None) -> None:
        """Run whole batches in order and require the expected outcome."""
        raise NotImplementedError

    def outputs(self, label: str, batch: int, stage: str) -> list[str]:
        """Log text of every attempt that the step made for one stage, oldest first."""
        raise NotImplementedError

    def batch_done(self, batch: int) -> bool:
        return incomplete(batch) is None

    # Shared parts.

    def require_loaded(self) -> None:
        missing = [batch for batch in BATCH_DATES if not self.batch_done(batch)]
        if missing:
            raise RuntimeError(f"Batches {missing} have not completed successfully; load the three batches first")

    def status(self, label: str) -> None:
        result = subprocess.run([sys.executable, "-m", "retail.ops.report"], env=self.env, check=True,
                                stdout=subprocess.PIPE, encoding="utf-8", errors="replace")
        save(self.evidence / f"{label}.txt", result.stdout)

    def snapshot(self, label: str) -> Path:
        target = self.evidence / f"{label}.txt"
        save(target, kpis(self.database, self.mock))
        return target

    def compare(self, before: Path, after: Path, name: str) -> None:
        self.facts[name] = compare(before, after, self.evidence / name)

    def latest_run_id(self) -> int:
        with connect() as conn:
            return conn.execute("SELECT coalesce(max(run_id), 0) FROM ops.pipeline_run").fetchone()[0]

    def attempts(self, label: str, since: int, batch: int, stage: str,
                 expected: list[str] | None) -> list[tuple[str, str]]:
        """Save the attempts recorded for one stage since a run id and require their statuses.

        ``expected=None`` asks for a successful last attempt and accepts failed ones before
        it: a transient failure that a retry resolved is not a defect of the pipeline.
        """
        with connect() as conn:
            rows = conn.execute("""
                SELECT run_id, status, coalesce(triggered_by, ''), coalesce(message, '') FROM ops.pipeline_run
                WHERE run_id > %s AND batch_id = %s AND stage = %s
                ORDER BY run_id
            """, (since, batch, stage)).fetchall()
        lines = ["run_id\tstatus\ttriggered_by\tmessage\n"]
        lines += ["\t".join(one_line(value) for value in row) + "\n" for row in rows]
        save(self.evidence / f"{label}.tsv", "".join(lines))
        found = [(status, message) for _, status, _, message in rows]
        statuses = [status for status, _ in found]
        if expected is None:
            if statuses[-1:] != ["SUCCESS"] or any(status != "FAILED" for status in statuses[:-1]):
                raise RuntimeError(f"Batch {batch} {stage}: expected one successful attempt, after failed "
                                   f"attempts at most, found {found}")
        elif statuses != expected:
            raise RuntimeError(f"Batch {batch} {stage}: expected attempts {expected}, found {found}")
        return found


class DirectScenario(Scenario):
    """Starts the wrapper commands itself, in DAG order. No Airflow is involved."""

    engine = "direct"
    blocked_reason = "Blocked: batch 2 is not complete"  # The database check (run_stage.incomplete).

    def prepare(self) -> None:
        super().prepare()
        self.facts["engine_note"] = "wrapper commands in DAG order without Airflow; the retry delay is not simulated"
        self._outputs = {}

    def run_batches(self, first, last, label, *, failed=False, extra_env=None):
        env = dict(self.env, **(extra_env or {}))
        transcript = []
        outcome = {}
        log = self.evidence / f"{label}.txt"
        try:
            for batch in range(first, last + 1):
                # With DATASET, the variables a DAG task passes to its command (STAGE_ENV).
                env["BATCH_ID"] = str(batch)
                env["RETAIL_TRIGGERED_BY"] = f"direct__{BATCH_DATES[batch]}"
                outcome[batch] = "interrupted"  # Replaced below, unless the batch is cut short.
                for stage in STAGES:
                    argv = stage_argv(stage, batch, self.mock)
                    for attempt in range(1, RETRIES + 2):
                        code, output, stopped = run_attempt(runnable(argv), env, self.step_timeout)
                        self._outputs.setdefault((label, batch, stage), []).append(output)
                        transcript.append(f"[batch {batch} {stage} attempt {attempt}]\n"
                                          f"$ {shlex.join(argv)}\n{output}exit_code={code}\n\n")
                        if isinstance(stopped, subprocess.TimeoutExpired):
                            transcript.append(f"stopped after {self.step_timeout:.0f} s (--step-timeout)\n")
                            raise RuntimeError(f"Step {label}: batch {batch} {stage} did not finish within "
                                               f"{self.step_timeout:.0f} s and was stopped. See {log}") from None
                        if stopped is not None:
                            transcript.append(f"stopped by {type(stopped).__name__}\n")
                            raise stopped
                        if code == 0:
                            break
                    else:
                        outcome[batch] = "failed"
                        break  # Later stages do not start, like downstream tasks of a failed task.
                else:
                    outcome[batch] = "success"
                if outcome[batch] != "success":
                    break  # Later batches of this step do not start either.
        finally:
            # Also after a timeout or a signal: what ran so far stays in the evidence.
            save(log, "".join(transcript))
            for batch in range(first, last + 1):
                save(self.evidence / f"{label}.batch{batch}.state.txt",
                     f"direct__{BATCH_DATES[batch]}\t{outcome.get(batch, 'not started')}\n")
        print(f"{label} -> {outcome} ({log})", flush=True)
        succeeded = all(outcome.get(batch) == "success" for batch in range(first, last + 1))
        if succeeded == failed:
            raise RuntimeError(f"Step {label}: expected {'a failed' if failed else 'a successful'} run. See {log}")

    def outputs(self, label, batch, stage):
        return list(self._outputs.get((label, batch, stage), []))


class AirflowScenario(Scenario):
    """Drives `airflow dags backfill`. Needs Airflow 2.10 on Linux and its metadata database."""

    engine = "airflow"
    # The Airflow-history check of the DAG refuses first; its text is the --blocked argument in the DAG.
    blocked_reason = "Blocked: the previous batch has no successful DagRun in Airflow"

    def prepare(self) -> None:
        super().prepare()
        if not DAG_FILE.is_file():
            raise RuntimeError(f"{DAG_FILE} was not found; run from the repository root")
        import airflow

        self.facts["airflow_version"] = airflow.__version__
        self.facts["backfill_environment"] = " ".join(f"{key}={value}" for key, value in BACKFILL_ENV.items())
        self._offsets = {}  # Step label -> size of every attempt log before the step started.
        # Checked before anything changes: pausing would freeze a load that the scheduler is running.
        self.require_idle()
        if self.pause():
            # A running scheduler would start the DagRuns that --reset-dagruns queues, without
            # the environment a step injects, and the backfill would then do nothing.
            self.facts["dag_paused_by_this_run"] = f"yes; unpause it with: airflow dags unpause {self.dag}"
            print(f"Paused {self.dag}. It stays paused; unpause it with: airflow dags unpause {self.dag}", flush=True)
            try:
                self.require_idle()  # The scheduler may have started a run in between.
            except RuntimeError:
                self.pause(False)
                del self.facts["dag_paused_by_this_run"]
                raise

    def pause(self, paused: bool = True) -> bool:
        """Pause or unpause the DAG. Returns whether that changed anything."""
        from airflow.models import DagModel

        model = DagModel.get_dagmodel(self.dag)
        if model is None or bool(model.is_paused) == paused:
            return False
        model.set_is_paused(is_paused=paused)
        return True

    def dagruns(self, state: str | None = None, batch: int | None = None) -> list:
        """DagRuns of the DAG, optionally only those in one state ("running", "queued") or of one batch."""
        from airflow.models.dagrun import DagRun
        from airflow.utils import timezone

        date = timezone.parse(BATCH_DATES[batch]) if batch is not None else None
        return DagRun.find(dag_id=self.dag, state=state, execution_date=date)

    def require_idle(self) -> None:
        """No DagRun may be running, and no DagRun that the DAG rejects may occupy the date of a batch."""
        running = self.dagruns("running")
        scheduled = [run.run_id for run in running if run.run_type != BACKFILL_RUN]
        if scheduled:
            raise RuntimeError(
                f"DagRun(s) {', '.join(scheduled)} of {self.dag} are running. A backfill would wait for them "
                "(max_active_runs=1) or skip its work. While the DAG is active, wait until they end and start "
                "again. A paused DAG starts no further task of a run: mark it failed in the Airflow UI "
                "(Browse > DAG Runs), then start again."
            )
        if running:
            raise RuntimeError(
                f"DagRun(s) {', '.join(run.run_id for run in running)} of {self.dag} belong to an `airflow dags "
                "backfill`. The scheduler never moves them on, whether the DAG is active or paused, and a new "
                "backfill of their date does not refuse them: it takes them over and stops their running task. "
                "Wait until that backfill ends. If it is not running any more (its container restarted, or it was "
                "killed), mark them failed in the Airflow UI (Browse > DAG Runs), then start again."
            )
        # The DAG rejects a DagRun whose data interval does not start at its logical date (batch_id).
        # A backfill on that date reuses such a run and records it as a backfill run, so the type
        # cannot tell; the interval can.
        rejected = [run.run_id for batch in BATCH_DATES for run in self.dagruns(batch=batch)
                    if run.data_interval_start is not None and run.data_interval_start != run.execution_date]
        if rejected:
            raise RuntimeError(
                f"DagRun(s) {', '.join(rejected)} of {self.dag} were created by Trigger DAG or `airflow dags test` "
                "on the date of a batch; a backfill may have reused them since. Their data interval is that of "
                "the batch before, so every backfill of that date reuses them and fails. Delete them in the "
                "Airflow UI (Browse > DAG Runs), then start again."
            )

    def stop_grace(self) -> float:
        """Seconds a stopped backfill gets: a task gets killed_task_cleanup_time to end its command."""
        from airflow.configuration import conf

        return conf.getfloat("core", "killed_task_cleanup_time", fallback=60.0) + 30.0

    def airflow(self, label, *args, extra_env=None):
        command = [sys.executable, "-m", "airflow", *args]
        path = self.evidence / f"{label}.txt"
        with path.open("w", encoding="utf-8", newline="\n") as output:
            settings = [f"{key}={value}" for key, value in BACKFILL_ENV.items()]
            print("$ " + shlex.join([*settings, "python", *command[1:]]), file=output, flush=True)
            # A session of its own, so that stopping a step reaches every process the backfill
            # forked: each task supervisor then stops its task as Airflow does, and on_kill stops
            # the wrapper, which records the attempt as FAILED.
            process = subprocess.Popen(command, env={**self.env, **BACKFILL_ENV, **(extra_env or {})},
                                       stdout=output, stderr=subprocess.STDOUT, start_new_session=True)
            try:
                code = process.wait(timeout=self.step_timeout)
            except BaseException as exc:
                ignore_hangup()
                timed_out = isinstance(exc, subprocess.TimeoutExpired)
                cause = f"--step-timeout of {self.step_timeout:.0f} s" if timed_out else type(exc).__name__
                print(f"\nstopping the backfill ({cause}): SIGTERM to its process group", file=output, flush=True)
                todo = self.stop(process, output)
                if todo:  # Kept where the operator finds it also when the terminal is gone.
                    print(todo, file=output, flush=True)
                    self.facts["left_in_airflow"] = todo.strip()
                if timed_out:
                    raise RuntimeError(f"Step {label} did not finish within {self.step_timeout:.0f} s and was "
                                       f"stopped. {todo}See {path}") from None
                warn(f"Step {label} was stopped. {todo}See {path}")
                raise
            print(f"\nexit_code={code}", file=output)
        print(f"{label} -> {code} ({path})", flush=True)
        return code, path

    def stop(self, process: subprocess.Popen, output) -> str:
        """Stop a backfill that was cut short. Returns what is left for the operator to do."""
        grace = self.stop_grace()
        ended = stop_session(process, grace)
        print(f"exit_code={process.returncode}; " + ("its processes ended" if ended else
              f"what was left of its process group after {grace:.0f} s was killed"), file=output, flush=True)
        try:
            running = [run.run_id for run in self.dagruns("running")]
            # --reset-dagruns queued every finished DagRun of the step, but the backfill had started only
            # the first one. A queued run that the scheduler created starts once the DAG is unpaused; a
            # queued backfill run waits for the next backfill of its date.
            queued = [run.run_id for run in self.dagruns("queued") if run.run_type != BACKFILL_RUN]
        except Exception as exc:  # The error that stopped the step matters more.
            return f"The DagRuns left could not be listed ({type(exc).__name__}: {exc}). "
        todo = ""
        if running:
            todo += (f"DagRun(s) {', '.join(running)} are still marked running: mark them failed in the Airflow UI "
                     "(Browse > DAG Runs) before the next run. ")
        if queued:
            todo += (f"DagRun(s) {', '.join(queued)} are queued and start as soon as the DAG is unpaused: mark them "
                     "failed in the Airflow UI before that if they should not run. ")
        return todo

    def state(self, batch: int) -> tuple[str, str]:
        runs = self.dagruns(batch=batch)
        listing = "".join(f"{run.run_id}\t{run.state}\n" for run in runs)
        return (str(runs[0].state) if len(runs) == 1 else f"{len(runs)} DagRuns"), listing

    def log_folder(self) -> Path:
        from airflow.configuration import conf

        return Path(conf.get("logging", "base_log_folder")) / f"dag_id={self.dag}"

    def log_sizes(self) -> dict[Path, int]:
        return {path: path.stat().st_size for path in self.log_folder().glob("run_id=*/task_id=*/attempt=*.log")}

    def run_batches(self, first, last, label, *, failed=False, extra_env=None):
        self.require_idle()
        self._offsets[label] = self.log_sizes()
        code, log = self.airflow(label, "dags", "backfill", self.dag, "-S", str(DAG_FILE.resolve()),
                                 "--start-date", BATCH_DATES[first], "--end-date", BATCH_DATES[last],
                                 "--reset-dagruns", "--yes", extra_env=extra_env)
        if "Backfill cannot be created" in log.read_text(encoding="utf-8", errors="replace"):
            raise RuntimeError(f"Airflow refused the backfill because the scheduler owns a running DagRun. See {log}")
        if (code != 0) != failed:
            raise RuntimeError(f"Step {label}: expected {'a failed' if failed else 'a successful'} run, but the "
                               f"backfill ended with exit code {code}. See {log}")
        expected = "failed" if failed else "success"
        for batch in range(first, last + 1):
            state, listing = self.state(batch)
            path = self.evidence / f"{label}.batch{batch}.state.txt"
            save(path, listing)
            if state != expected:
                raise RuntimeError(f"Step {label}: expected the Batch {batch} DagRun in state {expected}, "
                                   f"found {state}. See {path}")

    def outputs(self, label, batch, stage):
        """Only what the step wrote. Earlier steps leave their attempts in the same folders, and an
        attempt of a DagRun that was deleted since (or of an earlier metadata database) has the same
        file name as the new one with the same run id and try number: Airflow appends to that file."""
        before = self._offsets[label]
        texts = []
        for run in sorted(path for path in self.log_folder().glob("run_id=*") if BATCH_DATES[batch] in path.name):
            logs = (run / f"task_id={stage}").glob("attempt=*.log")
            for attempt in sorted(logs, key=lambda path: int(path.stem.partition("=")[2] or 0)):
                content = attempt.read_bytes()
                if attempt in before:
                    if len(content) == before[attempt]:
                        continue  # Not written by this step.
                    if len(content) > before[attempt]:  # Shorter than before: replaced, all of it is new.
                        content = content[before[attempt]:]
                text = content.decode("utf-8", errors="replace")
                save(self.evidence / f"{label}.{safe_name(run.name)}.{attempt.stem}.txt", text)
                texts.append(text)
        return texts

    def batch_done(self, batch: int) -> bool:
        return super().batch_done(batch) and self.state(batch)[0] == "success"


ENGINES = {"airflow": AirflowScenario, "direct": DirectScenario}


def require_cause(attempts, logs, shows_cause, cause: str) -> None:
    """Every failed attempt must show the cause, in its ops message or in its own log."""
    logs = list(logs)
    if logs and len(logs) != len(attempts):
        raise RuntimeError(f"Found {len(logs)} attempt logs for {len(attempts)} attempts; the logs cannot be "
                           "matched to the attempts (custom log_filename_template or remote logging?)")
    for number, (_, message) in enumerate(attempts, 1):
        log = logs[number - 1] if logs else ""
        if not shows_cause(message) and not shows_cause(log):
            raise RuntimeError(f"Attempt {number} failed for another reason than {cause}: {message!r}")


def rerun(scenario: Scenario) -> None:
    scenario.require_loaded()
    before = scenario.snapshot("before_batch2")
    cutoff = scenario.latest_run_id()
    env = None
    if scenario.mock:
        # The double fails once, so that the same run also shows a retry that succeeds.
        env = dict(FAIL_AT="transform", FAIL_BATCH="2", RETAIL_OPS_FAIL_ONCE="1",
                   RETAIL_OPS_FAULT_ID=uuid.uuid4().hex)
    scenario.run_batches(2, 2, "rerun_batch2", extra_env=env)
    after = scenario.snapshot("after_batch2")
    scenario.compare(before, after, "batch2.diff")
    # With team commands a failed attempt before the successful one is accepted and recorded.
    scenario.attempts("transform_attempts", cutoff, 2, "transform", ["FAILED", "SUCCESS"] if scenario.mock else None)
    scenario.outputs("rerun_batch2", 2, "transform")
    with connect() as conn:
        batches = conn.execute("""
            SELECT DISTINCT batch_id FROM ops.pipeline_run WHERE run_id > %s ORDER BY batch_id
        """, (cutoff,)).fetchall()
    if batches != [(2,)]:
        raise RuntimeError(f"Expected only Batch 2 to run again, found {batches}")
    scenario.status("final_pipeline_status")


def with_dataset(command: str) -> str:
    """A command for the operator that works on the database of this dataset.

    The scenarios are often started with an inline ``DATASET=standard ...``, which leaves the
    shell without DATASET; a command copied from a message would then work on retail_dev.
    """
    return f"DATASET={dataset()} {command}"


def require_clean_database(mock: bool) -> None:
    if mock:
        tables = ("ops.pipeline_run", "ops.mock_stage_state")
        create = with_dataset("python -m retail.ops.mock_stage init")
        empty = f"empty it with: {with_dataset('python -m retail.ops.mock_stage reset --yes')}"
    else:
        tables = ("ops.pipeline_run", "raw.pos_sales", "raw.online_sales", "raw.returns",
                  "dwh.fact_sales", "dwh.fact_returns")
        create = (f"the init commands of the team with DATASET={dataset()} "
                  "(python -m retail.ingest init, retail.dwh init, retail.mart init)")
        empty = f"initialise {db_name()} again with the team's init procedure"
    with connect() as conn:
        missing = [name for name in tables
                   if conn.execute("SELECT to_regclass(%s) IS NULL", (name,)).fetchone()[0]]
        if missing:
            raise RuntimeError(f"{', '.join(missing)} not found in {db_name()}; create the tables with {create}")
        loaded = [name for name in tables if conn.execute(
            sql.SQL("SELECT EXISTS (SELECT 1 FROM {})").format(sql.Identifier(*name.split(".")))).fetchone()[0]]
        if not mock and conn.execute("SELECT to_regclass('ops.mock_stage_state') IS NOT NULL").fetchone()[0]:
            empty += ("; rows that only the stage double wrote go with: "
                      f"{with_dataset('python -m retail.ops.mock_stage reset --yes')}, then remove its tables with: "
                      f"{with_dataset('python -m retail.ops.mock_stage drop')}")
    if loaded:
        raise RuntimeError("The interruption test starts from an empty, freshly initialised dataset database "
                           f"and loads the three batches itself, but {', '.join(loaded)} hold rows in {db_name()}; "
                           f"{empty}")


def maintenance_database() -> str:
    return os.getenv("RETAIL_MAINTENANCE_DB") or "postgres"


def reset_preflight(scenario: Scenario) -> None:
    """Check everything the database reset needs before any batch is loaded."""
    with connect() as conn:
        versions = require_matching_clients(conn, ("pg_dump", "pg_restore"))
        owner, may_create = conn.execute("""
            SELECT pg_get_userbyid(d.datdba) = current_user OR r.rolsuper, r.rolcreatedb OR r.rolsuper
            FROM pg_database AS d, pg_roles AS r
            WHERE d.datname = current_database() AND r.rolname = current_user
        """).fetchone()
        foreign = conn.execute(FOREIGN_SETTINGS).fetchall()
        grants = conn.execute(FOREIGN_GRANTS).fetchall()
        tablespace = conn.execute(FOREIGN_TABLESPACE).fetchone()
        others = len(conn.execute(OTHER_SESSIONS).fetchall())  # They block DROP DATABASE.
    scenario.facts.update(versions)
    if not owner or not may_create:
        raise RuntimeError(f"The test replaces {scenario.database} by a dump of its initial state: the "
                           "connecting role must own the database and have CREATEDB")
    if foreign:
        raise RuntimeError(
            f"The reset drops {scenario.database} and creates it again, and pg_restore applies the settings of the "
            "database only after that; this role cannot apply "
            + "; ".join(f"{setting} (for {role})" for role, setting in foreign)
            + ". Nothing was changed. Remove them for the test (ALTER DATABASE ... RESET, ALTER ROLE ... IN DATABASE "
            "... RESET) and set them again afterwards, or run the test as a superuser")
    if grants:
        raise RuntimeError(
            f"The reset drops {scenario.database} and creates it again, and pg_restore puts the privileges on the "
            "database back only after that, each as the role that granted it, which needs a superuser: "
            + "; ".join(f"{privilege} to {grantee} granted by {grantor}" for grantor, grantee, privilege in grants)
            + ". Nothing was changed. Have the owner grant them instead (REVOKE GRANT OPTION FOR ... ON DATABASE "
            "... FROM <grantor> CASCADE, then GRANT ... as the owner), or run the test as a superuser")
    if tablespace:
        raise RuntimeError(f"{scenario.database} lies in tablespace {tablespace[0]}, in which this role may not create "
                           "a database, so the reset could not create it again. Nothing was changed")
    if others:
        raise RuntimeError(f"{others} other session(s) are connected to {scenario.database}; stop the API "
                           "service and close other sessions, because the database is dropped and recreated")


def other_sessions() -> list[str]:
    with connect() as conn:
        rows = conn.execute(OTHER_SESSIONS).fetchall()
    return [f"pid {pid} ({name}, {state})" for pid, name, state in rows]


def wait_until_alone(timeout: float) -> list[str]:
    """Wait until no other client session is connected to the dataset database. Returns those left."""
    deadline = time.monotonic() + timeout
    while True:
        left = other_sessions()
        if not left or time.monotonic() >= deadline:
            return left
        time.sleep(2)


def rehearse_restore(dump: Path, database: str) -> None:
    """Restore the dump into a scratch database first, so that a restore problem drops nothing.

    pg_restore replays every ``ALTER ... OWNER TO`` of the dump, and PostgreSQL 16 lets the
    restoring role do that only for itself and roles it may SET ROLE to. An object of the
    dataset database that another role owns therefore stops the restore here, not after the
    real database has been dropped.
    """
    scratch = f"{database}_reset_rehearsal"
    with connect() as conn:
        if conn.execute("SELECT 1 FROM pg_database WHERE datname = %s", (scratch,)).fetchone():
            raise RuntimeError(f"Database {scratch} exists, probably left by an interrupted run; remove it "
                               f"with: dropdb {scratch} (add --force while sessions of this role are connected to it)")
    subprocess.run(["createdb", "-T", "template0", scratch], check=True)
    try:
        result = subprocess.run(["pg_restore", "--exit-on-error", "--single-transaction", "-d", scratch, str(dump)],
                                stdout=subprocess.PIPE, stderr=subprocess.STDOUT, encoding="utf-8", errors="replace")
    finally:
        report = drop_database(scratch)
        if report:
            warn(f"{report}Could not drop {scratch}. Remove it with: dropdb {scratch} (add --force while sessions "
                 "of this role are connected to it)")
    if result.returncode:
        reason = one_line(result.stdout)[-600:] or f"pg_restore exited with code {result.returncode}"
        raise RuntimeError(f"The dump of {database} cannot be restored by this role, so the test could not reset "
                           f"the database; nothing was dropped. {reason} -- A common cause is a schema or table "
                           "of the database that another role owns: create every object as the connecting role, "
                           "or move it with ALTER ... OWNER TO")


def restore_initial(dump: Path) -> None:
    """Replace the dataset database by the dump taken before the first batch.

    The database is dropped and created again, so objects that a stage creates later cannot
    survive the reset. Its owner, privileges and settings come back from the dump.
    """
    subprocess.run(["pg_restore", "--clean", "--if-exists", "--create", "--exit-on-error",
                    "-d", maintenance_database(), str(dump)], check=True)


def install_fault() -> None:
    # Reject the real Batch 2 transaction at COMMIT, after the DWH loader has written its rows.
    with connect() as conn:
        owned = conn.execute("""
            SELECT pg_get_userbyid(c.relowner) = current_user
                   OR (SELECT rolsuper FROM pg_roles WHERE rolname = current_user)
            FROM pg_class AS c WHERE c.oid = to_regclass('dwh.fact_sales')
        """).fetchone()
        if owned is None:
            raise RuntimeError("dwh.fact_sales does not exist")
        if not owned[0]:
            raise RuntimeError("The connecting role must own dwh.fact_sales to add and remove the test trigger")
        conn.execute(f"""
            CREATE OR REPLACE FUNCTION ops.{FAULT}() RETURNS trigger LANGUAGE plpgsql AS $$
            BEGIN
                RAISE EXCEPTION '{MARKER}';
            END;
            $$
        """)
        conn.execute(f"DROP TRIGGER IF EXISTS {FAULT} ON dwh.fact_sales")
        conn.execute(f"""
            CREATE CONSTRAINT TRIGGER {FAULT}
            AFTER INSERT OR UPDATE ON dwh.fact_sales DEFERRABLE INITIALLY DEFERRED
            FOR EACH ROW WHEN (NEW.batch_id = 2) EXECUTE FUNCTION ops.{FAULT}()
        """)


def remove_fault() -> bool:
    """Drop the test trigger and its function. Returns whether anything was there."""
    with connect() as conn:
        found = conn.execute(f"""
            SELECT EXISTS (SELECT 1 FROM pg_trigger WHERE tgname = '{FAULT}' AND NOT tgisinternal)
                   OR to_regprocedure('ops.{FAULT}()') IS NOT NULL
        """).fetchone()[0]
        if conn.execute("SELECT to_regclass('dwh.fact_sales') IS NOT NULL").fetchone()[0]:
            conn.execute(f"DROP TRIGGER IF EXISTS {FAULT} ON dwh.fact_sales")
        conn.execute(f"DROP FUNCTION IF EXISTS ops.{FAULT}()")
    return found


def cleanup_command() -> str:
    """The command that removes a test trigger left behind in the database of this dataset."""
    return with_dataset("python -m retail.ops.acceptance cleanup")


@contextmanager
def transform_fault(mock: bool, facts: dict | None = None):
    """Make the transform of Batch 2 fail inside its own transaction.

    ``facts`` (those of the scenario, which result.txt records) says meanwhile whether the test
    trigger is still in place and how to remove it.
    """
    if mock:
        yield {"FAIL_AT": "transform", "FAIL_BATCH": "2"}
        return
    facts = {} if facts is None else facts
    install_fault()
    facts["test_trigger"] = f"on {db_name()}; once no stage command is connected, remove it with: {cleanup_command()}"
    try:
        yield {}
    except BaseException:
        # A step that was cut short can leave a stage command running for a while. As long as the
        # trigger is there, it cannot commit Batch 2, so the trigger goes only once it has left.
        try:
            left = wait_until_alone(SESSION_WAIT)
            if left:
                warn(f"Still connected to {db_name()} after {SESSION_WAIT:.0f} s: {', '.join(left)}. The test "
                     "trigger stays, so that a stage command that is still running cannot commit Batch 2. When "
                     f"they have ended, remove it with: {cleanup_command()}")
            else:
                remove_fault()
                facts["test_trigger"] = "removed"
        except BaseException as exc:  # Keep the original error, also at a second signal.
            warn(f"The test trigger on {db_name()} could not be removed ({type(exc).__name__}: {exc}). Once the "
                 f"stage commands have ended, remove it with: {cleanup_command()}")
        raise
    remove_fault()
    facts["test_trigger"] = "removed"


def warehouse_fingerprints(scenario: Scenario, label: str) -> Path:
    target = scenario.evidence / f"{label}.txt"
    with connect() as conn:
        listing = table_fingerprints(conn, ("dwh", "mart"))
    if not listing:
        raise RuntimeError("Found no table in schemas dwh and mart to compare")
    save(target, listing)
    return target


def assert_transform_rolled_back(scenario: Scenario, tables_before: Path | None) -> None:
    with connect() as conn:
        if scenario.mock:
            remaining = conn.execute("""
                SELECT count(*) FROM ops.mock_stage_state
                WHERE batch_id = 2 AND stage IN ('transform', 'mart', 'reconcile')
            """).fetchone()[0]
        else:
            remaining = conn.execute("""
                SELECT (SELECT count(*) FROM dwh.fact_sales WHERE batch_id = 2) +
                       (SELECT count(*) FROM dwh.fact_returns WHERE return_batch_id = 2)
            """).fetchone()[0]
    lines = [f"committed_batch2_transform_rows={remaining}\n"]
    try:
        if remaining:
            raise RuntimeError(f"Found {remaining} committed Batch 2 transform rows after the failure")
        if tables_before is not None:
            # Facts alone could hide a dimension or mart change that was committed on its own.
            tables_after = warehouse_fingerprints(scenario, "after_failure_tables")
            try:
                verdict = compare(tables_before, tables_after, scenario.evidence / "rollback_tables.diff")
            except ValueError:
                lines.append("dwh_and_mart_tables=DIVERGED: see rollback_tables.diff\n")
                raise
            lines.append(f"dwh_and_mart_tables={verdict}\n")
    finally:
        save(scenario.evidence / "rollback.txt", "".join(lines))


def require_blocked(scenario: Scenario, since: int) -> None:
    """Since a run id, only the ingest of Batch 3 was attempted, and the ordering gate refused every attempt.

    Each engine must show its own check: the airflow engine the one on Airflow's history, the
    direct engine the one on the database.
    """
    attempts = scenario.attempts("blocked_ingest_attempts", since, 3, "ingest", ["FAILED"] * (RETRIES + 1))
    with connect() as conn:
        recorded = conn.execute("SELECT count(*) FROM ops.pipeline_run WHERE run_id > %s", (since,)).fetchone()[0]
    if recorded != len(attempts) or not all(message.startswith(scenario.blocked_reason) for _, message in attempts):
        raise RuntimeError(f"Batch 3 was not held back with '{scenario.blocked_reason} ...' while Batch 2 is "
                           f"incomplete: {recorded} attempts were recorded, those of its ingest are {attempts}")


def database_oid() -> int:
    """The OID of the dataset database; DROP DATABASE and CREATE DATABASE give it a new one."""
    with connect() as conn:
        return conn.execute("SELECT oid FROM pg_database WHERE datname = current_database()").fetchone()[0]


def database_changed(initial: int) -> str:
    """Whether the dataset database is another one than at the start: "no", "yes" or "unknown"."""
    try:
        return "no" if database_oid() == initial else "yes"
    except Exception:  # Dropped and not created again, or not reachable: assume the worst.
        return "unknown"


def return_command(database: str, dump: Path) -> str:
    """The command that brings the dataset database back to the state of the dump.

    dropdb without --force refuses while a session is connected, so that nothing is restored into
    the database as it is. It connects to the same maintenance database as pg_restore, so that it
    fails first, and drops nothing, when pg_restore could not connect there.
    """
    maintenance = maintenance_database()
    return (f"dropdb --if-exists --maintenance-db={maintenance} {database} "
            f"&& pg_restore --create -d {maintenance} {dump}")


def interrupt(scenario: Scenario) -> None:
    require_clean_database(scenario.mock)
    reset_preflight(scenario)
    initial = database_oid()
    folder = Path(tempfile.mkdtemp(prefix="retail-initial-"))
    dump = folder / f"{scenario.database}.dump"
    replaced = False
    try:
        subprocess.run(["pg_dump", "-Fc", "-f", str(dump), scenario.database], check=True)
        # In result.txt from now on: a process that is killed outright prints nothing.
        scenario.facts["initial_dump"] = str(dump)
        scenario.record("RUNNING")
        rehearse_restore(dump, scenario.database)
        # From here on the database may have been dropped and created again from the dump.
        replaced = True
        # Rehearse the reset itself while the database is still empty: a tool, ownership or
        # session problem then shows before the batches are loaded, not after.
        restore_initial(dump)
        scenario.run_batches(1, 3, "healthy_batches1_to_3")
        healthy = scenario.snapshot("healthy_kpis")
        restore_initial(dump)

        scenario.run_batches(1, 1, "interrupted_batch1")
        before = scenario.snapshot("before_failure")
        tables_before = None if scenario.mock else warehouse_fingerprints(scenario, "before_failure_tables")
        cutoff = scenario.latest_run_id()
        with transform_fault(scenario.mock, scenario.facts) as env:
            if not scenario.mock:
                scenario.record("RUNNING")  # Now with the way to remove the test trigger.
            scenario.run_batches(2, 2, "failed_batch2", failed=True, extra_env=env)
        if not scenario.mock:
            scenario.record("RUNNING")  # The test trigger is gone: nothing to remove after a kill.
        logs = scenario.outputs("failed_batch2", 2, "transform")
        attempts = scenario.attempts("failed_transform_attempts", cutoff, 2, "transform", ["FAILED"] * (RETRIES + 1))
        require_cause(attempts, logs, lambda text: MARKER in text, "the injected transaction fault")
        scenario.status("failure_pipeline_status")
        assert_transform_rolled_back(scenario, tables_before)
        after = scenario.snapshot("after_failure")
        scenario.compare(before, after, "rollback.diff")

        # Batch 3 must not start while Batch 2 is incomplete.
        cutoff = scenario.latest_run_id()
        scenario.run_batches(3, 3, "blocked_batch3", failed=True)
        scenario.outputs("blocked_batch3", 3, "ingest")
        require_blocked(scenario, cutoff)
        scenario.status("blocked_pipeline_status")

        scenario.run_batches(2, 2, "recovered_batch2")
        scenario.run_batches(3, 3, "recovered_batch3")
        recovered = scenario.snapshot("recovered_kpis")
        scenario.compare(healthy, recovered, "recovery.diff")
        scenario.status("recovered_pipeline_status")
    except BaseException:
        facts = scenario.facts  # result.txt: the terminal may be gone (hangup).
        changed = "no"
        if replaced:
            # Until the check below says otherwise, the reset may have got past DROP DATABASE.
            facts["database_changed"] = "unknown"
            facts["return_to_initial_state"] = return_command(scenario.database, dump)
            changed = facts["database_changed"] = database_changed(initial)
        if changed == "no":
            for key in ("initial_dump", "return_to_initial_state"):
                facts.pop(key, None)
            facts["database_changed"] = "no"
            shutil.rmtree(folder, ignore_errors=True)
            warn(f"{scenario.database} was not changed.")
        else:
            warn(f"The dump of the initial database was kept: {dump}\nOnce no other session is connected to "
                 f"{scenario.database}, return to the initial state with: {facts['return_to_initial_state']}")
        raise
    for key in ("initial_dump", "test_trigger"):  # Nothing is left for the operator to do.
        scenario.facts.pop(key, None)
    shutil.rmtree(folder, ignore_errors=True)


def sha256(path: Path) -> str:
    with path.open("rb") as stream:
        return hashlib.file_digest(stream, "sha256").hexdigest()


def rca(scenario: Scenario) -> None:
    origin = data_dir().resolve()
    expected = json.loads((origin / "MANIFEST.json").read_text(encoding="utf-8"))["sha256"][DAMAGED_FILE]
    if sha256(origin / DAMAGED_FILE) != expected:
        raise RuntimeError(f"Source {DAMAGED_FILE} does not match its Manifest")
    if not scenario.batch_done(1):
        scenario.run_batches(1, 1, "prerequisite_batch1")

    with tempfile.TemporaryDirectory(prefix="retail-rca-") as temp:
        copied = Path(temp) / scenario.dataset
        shutil.copytree(origin, copied)
        damaged = copied / DAMAGED_FILE
        content = bytearray(damaged.read_bytes())
        content[len(content) // 2] ^= 0xFF  # One byte in the middle of the compressed stream.
        damaged.write_bytes(content)
        actual = sha256(damaged)
        facts = [f"file={DAMAGED_FILE}\n", f"expected={expected}\n", f"damaged={actual}\n"]
        save(scenario.evidence / "hashes.txt", "".join(facts))

        cutoff = scenario.latest_run_id()
        # DATA_DIR is the name in contract section 6; the first skeleton of retail.common reads
        # DATA_ROOT instead. Both name the folder above <dataset>/, so the loader finds the copy either way.
        scenario.run_batches(2, 2, "damaged_batch2", failed=True, extra_env={"DATA_DIR": temp, "DATA_ROOT": temp})
        logs = scenario.outputs("damaged_batch2", 2, "ingest")
        attempts = scenario.attempts("failed_ingest_attempts", cutoff, 2, "ingest", ["FAILED"] * (RETRIES + 1))

        def shows_cause(text: str) -> bool:
            if actual in text:
                return True
            named = DAMAGED_FILE in text and re.search(r"sha|checksum|hash|digest", text, re.IGNORECASE)
            return bool(named) and not scenario.mock

        require_cause(attempts, logs, shows_cause, f"the damaged {DAMAGED_FILE}")
        scenario.status("failure_pipeline_status")

        # The repair: put the healthy file back and check it against the Manifest again.
        shutil.copyfile(origin / DAMAGED_FILE, damaged)
        repaired = sha256(damaged)
        save(scenario.evidence / "hashes.txt", "".join([*facts, f"repaired={repaired}\n"]))
        if repaired != expected:
            raise RuntimeError("The repaired file still differs from its Manifest")

    # The retest reads the verified files from the regular DATA_DIR. A loader that records
    # the path of a file would otherwise store the temporary folder as a second source.
    scenario.run_batches(2, 2, "repaired_batch2")
    scenario.status("repaired_pipeline_status")


RUNNERS = {"rerun": rerun, "interrupt": interrupt, "rca": rca}


def _terminate(signum, _frame) -> None:
    # Leave through the finally blocks: the test trigger and temporary folders are removed.
    ignore_hangup()
    raise SystemExit(128 + signum)


def _interrupt(signum, frame) -> None:
    ignore_hangup()
    signal.default_int_handler(signum, frame)  # KeyboardInterrupt, as without this handler.


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("scenario", choices=(*RUNNERS, "cleanup"))
    parser.add_argument("--engine", choices=tuple(ENGINES), default="airflow")
    parser.add_argument("--mock", action="store_true", help="Use the stage double and its synthetic KPIs")
    parser.add_argument("--evidence", type=Path, help="Evidence folder; it is emptied first")
    parser.add_argument("--step-timeout", type=float, default=7200.0,
                        help="Seconds one backfill or one stage attempt may take; 0 means no limit")
    args = parser.parse_args(argv)
    for name, handler in (("SIGTERM", _terminate), ("SIGHUP", _terminate), ("SIGINT", _interrupt)):
        number = getattr(signal, name, None)
        # A signal that the caller ignores (nohup: SIGHUP) stays ignored, also for what this starts.
        if number is not None and signal.getsignal(number) != signal.SIG_IGN:
            signal.signal(number, handler)

    if args.scenario == "cleanup":
        print(f"Removed the test trigger from {db_name()}." if remove_fault() else f"Nothing to remove in {db_name()}.")
        return 0

    mode = "mock" if args.mock else "team"
    evidence = args.evidence or Path("docs/evidence") / FOLDERS[args.scenario] / f"{args.engine}-{mode}" / dataset()
    claim(evidence)
    scenario = ENGINES[args.engine](args.scenario, evidence, args.mock, args.step_timeout or None)
    scenario.record("RUNNING")
    try:
        scenario.prepare()
        RUNNERS[args.scenario](scenario)
    except BaseException as exc:
        scenario.record("FAILED", exc)
        raise
    scenario.record("PASSED")
    print(f"PASS: {args.scenario} ({scenario.dataset}, {args.engine}, {mode}); evidence in {evidence}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
