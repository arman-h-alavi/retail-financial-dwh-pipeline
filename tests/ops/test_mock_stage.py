import hashlib
import json
from contextlib import contextmanager
from types import SimpleNamespace

import pytest

from retail.ops import mock_stage


class Database:
    """Minimal stand-in for the dataset database of the stage double."""

    def __init__(self):
        self.state = {}  # (batch, stage) -> (rows, kpi), committed.
        self.faults = set()
        self.loaded = set()  # Real tables that hold rows.
        self.committed = 0
        self.pending = {}  # The state as the latest connection sees it, its uncommitted writes included.

    @contextmanager
    def connect(self):
        pending_state, pending_faults = dict(self.state), set(self.faults)
        self.pending = pending_state

        def execute(query, params=None):
            # repr() instead of as_string(): psycopg 3.1 cannot render an identifier without a connection.
            text = query if isinstance(query, str) else repr(query)
            row = None
            if "to_regclass" in text:
                row = (True,)
            elif "SELECT EXISTS" in text:
                row = (any(f"Identifier('{schema}', '{table}')" in text for schema, table in self.loaded),)
            elif "FROM ops.mock_stage_state" in text:
                row = (1,) if (params[0], params[1]) in pending_state else None
            elif "INSERT INTO ops.mock_stage_state" in text:
                pending_state[(params[0], params[1])] = (params[2], params[3])
            elif "INSERT INTO ops.mock_stage_fault" in text:
                row = None if params in pending_faults else (1,)
                pending_faults.add(params)
            else:
                raise AssertionError(f"unexpected query: {text}")
            return SimpleNamespace(fetchone=lambda: row)

        yield SimpleNamespace(execute=execute)
        self.state, self.faults = pending_state, pending_faults  # Reached only without an exception.
        self.committed += 1


@pytest.fixture
def stage(tmp_path, monkeypatch, capsys):
    """Run a stage of the double against fake data files and a fake database."""
    root = tmp_path / "dev"
    root.mkdir()
    manifest = {"sha256": {}, "stats": {"batches": {str(batch): {"pos": 60, "online": 30, "returns": 10}
                                                    for batch in (1, 2, 3)}}}
    for batch in (1, 2, 3):
        for name in (f"pos_batch_{batch:02}.csv.gz", f"online_batch_{batch:02}.jsonl.gz",
                     f"returns_batch_{batch:02}.csv.gz"):
            (root / name).write_bytes(name.encode())
            manifest["sha256"][name] = hashlib.sha256(name.encode()).hexdigest()
    (root / "MANIFEST.json").write_text(json.dumps(manifest), encoding="utf-8")
    database = Database()
    monkeypatch.setattr(mock_stage, "connect", database.connect)
    monkeypatch.setattr(mock_stage, "data_dir", lambda: root)
    monkeypatch.setenv("RETAIL_OPS_MOCK_DELAY", "0")
    for name in ("FAIL_AT", "FAIL_BATCH", "RETAIL_OPS_FAIL_ONCE", "RETAIL_OPS_FAULT_ID", "BATCH_ID",
                 "RETAIL_OPS_MOCK_TX_DELAY"):
        monkeypatch.delenv(name, raising=False)

    def run(*argv):
        code = mock_stage.main(list(argv))
        return code, json.loads(capsys.readouterr().out.strip().splitlines()[-1])

    return SimpleNamespace(run=run, database=database, root=root)


def test_double_follows_the_command_contract(stage):
    code, summary = stage.run("ingest", "--batch", "2")
    assert code == 0
    assert (summary["stage"], summary["batch_id"], summary["status"]) == ("ingest", 2, "SUCCESS")
    assert (summary["rows_in"], summary["rows_valid"], summary["rows_rejected"]) == (100, 100, 0)
    assert summary["message"].startswith(mock_stage.MOCK_PREFIX)  # A double never looks like a real run.
    assert stage.database.state == {(2, "ingest"): (100, 200)}


def test_stage_needs_the_result_of_the_stage_before_it(stage):
    code, summary = stage.run("validate", "--batch", "1")
    assert (code, summary["status"]) == (1, "FAILED")
    # A failed attempt of the double is marked like a successful one.
    assert summary["message"] == f"{mock_stage.MOCK_PREFIX}: Batch 1 has no committed ingest result"
    assert stage.database.state == {}


def test_ingest_detects_a_damaged_file(stage):
    (stage.root / "pos_batch_02.csv.gz").write_bytes(b"damaged")
    code, summary = stage.run("ingest", "--batch", "2")
    assert (code, summary["status"]) == (1, "FAILED")
    assert summary["message"].startswith(f"{mock_stage.MOCK_PREFIX}: SHA-256 mismatch for pos_batch_02.csv.gz: expected ")
    assert hashlib.sha256(b"damaged").hexdigest() in summary["message"]
    assert stage.database.state == {}


def test_controlled_failure_rolls_the_stage_back(stage, monkeypatch):
    monkeypatch.setenv("FAIL_AT", "transform")
    stage.run("ingest", "--batch", "2")
    stage.run("validate", "--batch", "2")
    for _ in range(3):  # FAIL_BATCH defaults to 2; every attempt fails.
        code, summary = stage.run("transform", "--batch", "2")
        assert (code, summary["status"]) == (1, "FAILED")
        assert mock_stage.MARKER in summary["message"]
    assert (2, "transform") not in stage.database.state
    stage.run("ingest", "--batch", "1")
    stage.run("validate", "--batch", "1")
    assert stage.run("transform", "--batch", "1")[0] == 0  # Another batch is not affected.


def test_fail_once_fails_only_the_first_attempt_of_a_fault(stage, monkeypatch):
    monkeypatch.setenv("FAIL_AT", "transform")
    monkeypatch.setenv("RETAIL_OPS_FAIL_ONCE", "1")
    monkeypatch.setenv("RETAIL_OPS_FAULT_ID", "run-a")
    stage.run("ingest", "--batch", "2")
    stage.run("validate", "--batch", "2")
    assert stage.run("transform", "--batch", "2")[0] == 1
    assert (2, "transform") not in stage.database.state
    assert stage.run("transform", "--batch", "2")[0] == 0  # The retry succeeds.
    monkeypatch.setenv("RETAIL_OPS_FAULT_ID", "run-b")
    assert stage.run("transform", "--batch", "2")[0] == 1  # A new fault id fails once again.


def test_transaction_delay_keeps_the_write_uncommitted(stage, monkeypatch):
    slept = []

    def sleep(seconds):
        # What the open transaction has written so far, and what is committed.
        slept.append((seconds, dict(stage.database.pending), dict(stage.database.state)))

    monkeypatch.setattr(mock_stage.time, "sleep", sleep)
    stage.run("ingest", "--batch", "1")
    assert [seconds for seconds, _, _ in slept] == [0.0]  # Without the variable only the simulated work time passes.
    monkeypatch.setenv("RETAIL_OPS_MOCK_TX_DELAY", "1.5")
    slept.clear()
    assert stage.run("validate", "--batch", "1")[0] == 0
    assert [seconds for seconds, _, _ in slept] == [0.0, 1.5]
    # The second pause falls between the write and the commit.
    _, written, committed = slept[1]
    assert (1, "validate") in written
    assert (1, "validate") not in committed
    assert (1, "validate") in stage.database.state


def test_a_stop_during_the_transaction_delay_commits_nothing(stage, monkeypatch):
    stage.run("ingest", "--batch", "2")
    monkeypatch.setenv("RETAIL_OPS_MOCK_TX_DELAY", "30")
    written = []

    def stopped(seconds):
        if seconds == 30:
            written.append(dict(stage.database.pending))
            raise KeyboardInterrupt  # Stands in for the stop; SIGTERM ends the process at this point.

    monkeypatch.setattr(mock_stage.time, "sleep", stopped)
    with pytest.raises(KeyboardInterrupt):
        mock_stage.main(["validate", "--batch", "2"])
    assert len(written) == 1 and (2, "validate") in written[0]  # The stop came after the write ...
    assert set(stage.database.state) == {(2, "ingest")}  # ... and the write was rolled back.


def test_double_refuses_to_run_next_to_real_data(stage):
    stage.database.loaded.add(("dwh", "fact_sales"))
    code, summary = stage.run("ingest", "--batch", "1")
    assert (code, summary["status"]) == (1, "FAILED")
    assert "dwh.fact_sales holds loaded rows" in summary["message"]
    assert stage.database.state == {}


def test_batch_comes_from_the_option_or_the_environment(stage, monkeypatch):
    with pytest.raises(SystemExit):
        mock_stage.main(["ingest"])
    monkeypatch.setenv("BATCH_ID", "3")
    assert stage.run("ingest")[1]["batch_id"] == 3


def test_reset_needs_confirmation_and_an_unloaded_database(monkeypatch, capsys):
    with pytest.raises(SystemExit) as error:
        mock_stage.main(["reset"])
    assert error.value.code == 2

    executed = []

    @contextmanager
    def connect():
        yield SimpleNamespace(execute=lambda query, params=None: executed.append(query))

    monkeypatch.setattr(mock_stage, "connect", connect)
    monkeypatch.setattr(mock_stage, "loaded_table", lambda conn: "raw.pos_sales")
    capsys.readouterr()
    with pytest.raises(SystemExit) as error:
        mock_stage.main(["reset", "--yes"])
    assert error.value.code == 1
    assert "raw.pos_sales holds loaded rows" in capsys.readouterr().err
    assert executed == []
    monkeypatch.setattr(mock_stage, "loaded_table", lambda conn: None)
    assert mock_stage.main(["reset", "--yes"]) == 0
    assert executed == ["TRUNCATE ops.pipeline_run, ops.mock_stage_state, ops.mock_stage_fault RESTART IDENTITY"]
