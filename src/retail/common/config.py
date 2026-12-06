"""Central config. DATASET: dev | standard | fixture | lab (env DATASET, default dev)."""
import os
from pathlib import Path

VALID = {"dev": "retail_dev", "standard": "retail_standard",
         "fixture": "retail_fixture", "lab": "retail_lab"}


def dataset() -> str:
    ds = os.getenv("DATASET", "dev")
    if ds not in VALID:
        raise ValueError(f"DATASET must be one of {sorted(VALID)}, got {ds!r}")
    return ds


def dbname() -> str:
    return VALID[dataset()]


def data_dir() -> Path:
    base = Path(os.getenv("DATA_ROOT", "data"))
    return base / ("standard" if dataset() == "standard" else "dev")
