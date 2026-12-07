"""The functions of contract section 6 for retail.ops, whatever shape retail.common has.

retail.common belongs to Person 5. Section 6 of the team contract fixes its functions:
dataset(), db_name(ds=None), data_dir(ds=None), connect(ds=None, *, readonly=False) and
emit_summary(). The first skeleton in the repository differs: dbname() instead of db_name(),
connect(readonly=False, autocommit=False), which always opens the database of DATASET, and
DATA_ROOT instead of DATA_DIR. retail.ops imports these names from here, so it runs on both.
Where retail.common has the function of the contract, the call goes straight to it.
"""

import inspect
import os
from contextlib import contextmanager
from pathlib import Path

from retail.common import config as _config
from retail.common import db as _db
from retail.common.summary import emit_summary

__all__ = ["connect", "data_dir", "dataset", "db_name", "emit_summary"]


def _takes(function, parameter: str) -> bool:
    return parameter in inspect.signature(function).parameters


@contextmanager
def _dataset(ds: str | None):
    """Let a function that only reads DATASET work on another dataset for the length of one call."""
    if ds is None or ds == os.environ.get("DATASET", "dev"):
        yield
        return
    saved = os.environ.get("DATASET")
    os.environ["DATASET"] = ds
    try:
        yield
    finally:
        if saved is None:
            os.environ.pop("DATASET", None)
        else:
            os.environ["DATASET"] = saved


def dataset() -> str:
    return _config.dataset()


def db_name(ds: str | None = None) -> str:
    if hasattr(_config, "db_name"):
        return _config.db_name(ds)
    return "retail_" + (ds or dataset())


def data_dir(ds: str | None = None) -> Path:
    if _takes(_config.data_dir, "ds"):
        return _config.data_dir(ds)
    # The skeleton reads DATA_ROOT. DATA_DIR, the name in the contract, wins when it is set, so a
    # caller can point the stage commands at another folder the same way under both shapes.
    root = os.getenv("DATA_DIR")
    if root:
        return Path(root) / (ds or dataset())
    with _dataset(ds):
        return _config.data_dir()


def connect(ds: str | None = None, *, readonly: bool = False):
    if _takes(_db.connect, "ds"):
        return _db.connect(ds, readonly=readonly)
    # The skeleton takes readonly as its first parameter: connect("dev") would open a read-only
    # session of the API role there. Its database is always the one of DATASET.
    with _dataset(ds):
        return _db.connect(readonly=readonly)
