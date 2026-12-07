import json
import pathlib

import pytest

from retail.common import config, emit_summary


def test_summary_last_line_json(capsys, monkeypatch):
    monkeypatch.setenv("DATASET", "dev")
    emit_summary("validate", 2, rows_in=10, rows_valid=10, rows_rejected=0, rows_duplicate=0)
    last = capsys.readouterr().out.strip().splitlines()[-1]
    d = json.loads(last)
    assert d["stage"] == "validate" and d["batch_id"] == 2 and d["dataset"] == "dev"
    assert d["status"] == "SUCCESS" and d["rows_in"] == 10


def test_defaults(monkeypatch):
    monkeypatch.delenv("DATASET", raising=False)
    monkeypatch.delenv("DATA_DIR", raising=False)
    assert config.dataset() == "dev"
    assert config.db_name() == "retail_dev"
    assert config.db_name("fixture") == "retail_fixture"
    assert config.data_dir() == pathlib.Path("data/dev")


def test_data_dir_env(monkeypatch):
    monkeypatch.setenv("DATA_DIR", "/data")
    monkeypatch.setenv("DATASET", "standard")
    assert config.data_dir() == pathlib.Path("/data/standard")


def test_dataset_invalid(monkeypatch):
    monkeypatch.setenv("DATASET", "prod")
    with pytest.raises(ValueError):
        config.dataset()
