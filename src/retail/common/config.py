"""Contract section 6. DATASET: dev | standard (default dev)."""
import os
import pathlib

_DATASETS = ("dev", "standard")


def dataset() -> str:
    ds = os.getenv("DATASET", "dev")
    if ds not in _DATASETS:
        raise ValueError(f"DATASET must be one of {_DATASETS}, got {ds!r}")
    return ds


def db_name(ds: str | None = None) -> str:
    return "retail_" + (ds or dataset())


def data_dir(ds: str | None = None) -> pathlib.Path:
    """Files live in DATA_DIR/<dataset>/ (DATA_DIR defaults to ./data)."""
    return pathlib.Path(os.getenv("DATA_DIR", "data")) / (ds or dataset())
