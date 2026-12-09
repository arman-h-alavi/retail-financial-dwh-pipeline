from __future__ import annotations

import os
import subprocess
import sys
from pathlib import Path

import pytest

from retail.common.config import data_dir

REPO_ROOT = Path(__file__).resolve().parents[2]
GENERATE_SCRIPT = REPO_ROOT / "tools" / "generate.py"


def pytest_configure(config: pytest.Config) -> None:
    config.addinivalue_line(
        "markers",
        "integration: tests requiring a running PostgreSQL instance",
    )


@pytest.fixture(scope="session", autouse=True)
def ensure_dev_dataset(tmp_path_factory: pytest.TempPathFactory) -> None:
    """Generate deterministic dev dataset in a temp DATA_DIR when data/dev is absent (e.g. in CI)."""
    dev_dir = data_dir("dev")
    if (dev_dir / "MANIFEST.json").exists() and (dev_dir / "quality_fixture.jsonl").exists():
        return

    if not GENERATE_SCRIPT.exists():
        pytest.fail(f"Dev dataset missing at {dev_dir} and generator not found at {GENERATE_SCRIPT}")

    tmp_base = tmp_path_factory.mktemp("ci_data")
    tmp_dev_dir = tmp_base / "dev"
    subprocess.run(
        [
            sys.executable,
            str(GENERATE_SCRIPT),
            "--rows",
            "10000",
            "--seed",
            "42",
            "--out",
            str(tmp_dev_dir),
            "retail",
        ],
        check=True,
    )
    os.environ["DATA_DIR"] = str(tmp_base)
