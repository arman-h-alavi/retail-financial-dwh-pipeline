import json

import pytest

from retail.common import config, emit_summary


def test_summary_last_line_json(capsys):
    emit_summary("validate", 2, rows_in=10, rows_valid=9)
    last = capsys.readouterr().out.strip().splitlines()[-1]
    assert json.loads(last) == {"stage": "validate", "batch_id": 2, "rows_in": 10, "rows_valid": 9}


def test_dataset_default(monkeypatch):
    monkeypatch.delenv("DATASET", raising=False)
    assert config.dbname() == "retail_dev"


def test_dataset_invalid(monkeypatch):
    monkeypatch.setenv("DATASET", "prod")
    with pytest.raises(ValueError):
        config.dbname()
