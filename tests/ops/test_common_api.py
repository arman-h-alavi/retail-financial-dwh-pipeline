import os
from pathlib import Path
from types import SimpleNamespace

import pytest

from retail.ops import common_api


def _dataset():
    return os.environ.get("DATASET", "dev")


@pytest.fixture
def skeleton(monkeypatch):
    """retail.common as in the first skeleton: dbname(), data_dir() on DATA_ROOT, connect(readonly, autocommit)."""
    calls = []

    def connect(readonly=False, autocommit=False):
        calls.append((os.environ.get("DATASET"), readonly, autocommit))
        if os.environ.get("DATASET") == "broken":
            raise RuntimeError("cannot connect")
        return "connection"

    def data_dir():
        calls.append((os.environ.get("DATASET"), "data_dir"))
        return Path(os.getenv("DATA_ROOT", "data")) / ("standard" if _dataset() == "standard" else "dev")

    monkeypatch.setattr(common_api, "_config", SimpleNamespace(
        dataset=_dataset, dbname=lambda: "retail_" + _dataset(), data_dir=data_dir))
    monkeypatch.setattr(common_api, "_db", SimpleNamespace(connect=connect))
    monkeypatch.setenv("DATASET", "dev")
    monkeypatch.delenv("DATA_DIR", raising=False)
    monkeypatch.setenv("DATA_ROOT", "/team/data")
    return calls


@pytest.fixture
def contract(monkeypatch):
    """retail.common as contract section 6 describes it."""
    calls = []

    def connect(ds=None, *, readonly=False):
        calls.append(("connect", ds, readonly, os.environ.get("DATASET")))
        return "connection"

    def data_dir(ds=None):
        calls.append(("data_dir", ds))
        return Path("/contract") / (ds or _dataset())

    monkeypatch.setattr(common_api, "_config", SimpleNamespace(
        dataset=_dataset, db_name=lambda ds=None: "db_" + (ds or _dataset()), data_dir=data_dir))
    monkeypatch.setattr(common_api, "_db", SimpleNamespace(connect=connect))
    monkeypatch.setenv("DATASET", "dev")
    monkeypatch.setenv("DATA_DIR", "/ignored")
    return calls


def test_db_name_without_the_contract_function(skeleton):
    assert common_api.db_name() == "retail_dev"
    assert common_api.db_name("standard") == "retail_standard"


def test_connect_never_passes_the_dataset_as_readonly(skeleton):
    # connect("dev") of the skeleton would be connect(readonly="dev"): a read-only API session.
    assert common_api.connect("dev") == "connection"
    assert common_api.connect() == "connection"
    assert skeleton == [("dev", False, False), ("dev", False, False)]


def test_connect_to_another_dataset_restores_dataset(skeleton, monkeypatch):
    common_api.connect("standard", readonly=True)
    assert skeleton == [("standard", True, False)]
    assert os.environ["DATASET"] == "dev"

    monkeypatch.delenv("DATASET")
    common_api.connect("standard")
    assert skeleton[-1] == ("standard", False, False)
    assert "DATASET" not in os.environ


def test_dataset_is_restored_when_connect_fails(skeleton):
    with pytest.raises(RuntimeError, match="cannot connect"):
        common_api.connect("broken")
    assert os.environ["DATASET"] == "dev"


def test_data_dir_prefers_the_contract_variable(skeleton, monkeypatch):
    assert common_api.data_dir() == Path("/team/data/dev")  # The skeleton's own DATA_ROOT.
    assert common_api.data_dir("standard") == Path("/team/data/standard")
    assert skeleton == [("dev", "data_dir"), ("standard", "data_dir")]
    assert os.environ["DATASET"] == "dev"

    monkeypatch.setenv("DATA_DIR", "/contract/data")
    assert common_api.data_dir() == Path("/contract/data/dev")
    assert common_api.data_dir("standard") == Path("/contract/data/standard")


def test_contract_functions_are_used_as_they_are(contract):
    assert common_api.db_name("standard") == "db_standard"
    assert common_api.data_dir("standard") == Path("/contract/standard")
    assert common_api.connect("standard", readonly=True) == "connection"
    assert contract == [("data_dir", "standard"), ("connect", "standard", True, "dev")]


def test_the_repository_retail_common_is_supported(monkeypatch):
    monkeypatch.setenv("DATASET", "standard")
    assert common_api.dataset() == "standard"
    assert common_api.db_name() == "retail_standard"
    assert common_api.db_name("dev") == "retail_dev"
