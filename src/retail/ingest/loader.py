from __future__ import annotations

import csv
import gzip
import hashlib
import json
import pathlib
from datetime import datetime, timezone
from typing import Any

import psycopg

from retail.common.config import data_dir, dataset
from retail.common.db import connect

REF_FILES: list[tuple[str, str, list[str]]] = [
    ("customers.csv", "raw.customers", ["customer_id", "segment", "region"]),
    ("products.csv", "raw.products", ["product_id", "category", "product_name"]),
    ("stores.csv", "raw.stores", ["store_id", "channel", "region"]),
    ("customer_changes.csv", "raw.customer_changes", ["customer_id", "segment", "effective_ts"]),
]


def sha256_file(path: pathlib.Path) -> str:
    digest = hashlib.sha256()
    with path.open("rb") as f:
        for chunk in iter(lambda: f.read(65536), b""):
            digest.update(chunk)
    return digest.hexdigest().lower()


def parse_manifest(base_or_file: pathlib.Path) -> dict[str, Any]:
    manifest_path = base_or_file / "MANIFEST.json" if base_or_file.is_dir() else base_or_file
    if not manifest_path.exists():
        raise FileNotFoundError(f"MANIFEST.json not found at {manifest_path}")
    with manifest_path.open("r", encoding="utf-8") as f:
        return json.load(f)


def _manifest_entry(manifest: dict[str, Any], filename: str) -> dict[str, Any]:
    target_base = pathlib.Path(filename).name
    candidates: list[Any] = [manifest]
    for key in ("files", "sha256", "checksums", "hashes", "artifacts", "entries"):
        if key in manifest:
            candidates.append(manifest[key])

    for container in candidates:
        if isinstance(container, dict):
            for key, val in container.items():
                if pathlib.Path(str(key)).name == target_base:
                    if isinstance(val, dict):
                        return val
                    if isinstance(val, str):
                        return {"sha256": val}
        elif isinstance(container, list):
            for item in container:
                if not isinstance(item, dict):
                    continue
                raw_name = (
                    item.get("filename")
                    or item.get("name")
                    or item.get("file")
                    or item.get("path")
                )
                if raw_name and pathlib.Path(str(raw_name)).name == target_base:
                    return item

    raise ValueError(
        f"File '{filename}' not found in MANIFEST.json (top-level keys: {list(manifest.keys())})"
    )


def _extract_expected_rows(
    manifest: dict[str, Any],
    entry: dict[str, Any],
    filename: str,
    batch_id: int | None,
) -> int | None:
    for field in ("rows", "row_count"):
        if field in entry and entry[field] is not None:
            return int(entry[field])

    target_base = pathlib.Path(filename).name
    for counts_key in ("row_counts", "counts", "rows"):
        counts_map = manifest.get(counts_key)
        if isinstance(counts_map, dict):
            for k, v in counts_map.items():
                if pathlib.Path(str(k)).name == target_base and v is not None:
                    return int(v)

    stats = manifest.get("stats")
    if isinstance(stats, dict):
        if batch_id is None:
            ref_key = target_base.removesuffix(".csv")
            if ref_key in stats and isinstance(stats[ref_key], (int, str)):
                return int(stats[ref_key])
        else:
            batches = stats.get("batches")
            if isinstance(batches, dict):
                candidates = {
                    str(batch_id),
                    f"0{batch_id}",
                    f"batch_{batch_id}",
                    f"batch_0{batch_id}",
                }
                batch_stats: dict[str, Any] | None = None
                for b_key, b_val in batches.items():
                    norm_key = str(b_key).replace("batch_", "").lstrip("0") or "0"
                    if str(b_key) in candidates or norm_key == str(batch_id):
                        if isinstance(b_val, dict):
                            batch_stats = b_val
                            break
                if batch_stats is not None:
                    metric_key = (
                        "pos"
                        if target_base.startswith("pos_")
                        else ("online" if target_base.startswith("online_") else "returns")
                    )
                    if metric_key in batch_stats and batch_stats[metric_key] is not None:
                        return int(batch_stats[metric_key])
    return None


def _open_text(path: pathlib.Path):
    if path.suffix == ".gz":
        return gzip.open(path, "rt", encoding="utf-8", newline="")
    return path.open("r", encoding="utf-8", newline="")


def copy_csv_file(
    cur: psycopg.Cursor[Any],
    path: pathlib.Path,
    table: str,
    columns: list[str],
    batch_id: int | None,
    loaded_at: datetime,
    *,
    empty_to_none: bool = True,
) -> int:
    source_file = path.name
    cur.execute(f"DELETE FROM {table} WHERE source_file = %s", (source_file,))

    prefix_cols = (["batch_id"] if batch_id is not None else []) + ["source_file", "row_num"]
    all_cols = prefix_cols + columns + ["loaded_at"]
    copy_sql = f"COPY {table} ({', '.join(all_cols)}) FROM STDIN"

    row_num = 0
    with _open_text(path) as f, cur.copy(copy_sql) as copy:
        reader = csv.DictReader(f)
        for row in reader:
            row_num += 1
            prefix_vals: list[Any] = ([batch_id] if batch_id is not None else []) + [source_file, row_num]
            data_vals: list[Any] = []
            for col in columns:
                val = row.get(col)
                if empty_to_none and val == "":
                    val = None
                data_vals.append(val)
            copy.write_row(prefix_vals + data_vals + [loaded_at])
    return row_num


def copy_jsonl_file(
    cur: psycopg.Cursor[Any],
    path: pathlib.Path,
    table: str = "raw.online_sales",
    batch_id: int = 0,
    loaded_at: datetime | None = None,
) -> int:
    ts = loaded_at or datetime.now(timezone.utc)
    source_file = path.name
    cur.execute(f"DELETE FROM {table} WHERE source_file = %s", (source_file,))
    copy_sql = f"COPY {table} (batch_id, source_file, row_num, raw_line, loaded_at) FROM STDIN"

    row_num = 0
    with _open_text(path) as f, cur.copy(copy_sql) as copy:
        for line in f:
            stripped = line.rstrip("\r\n")
            if not stripped:
                continue
            row_num += 1
            copy.write_row([batch_id, source_file, row_num, stripped, ts])
    return row_num


def _upsert_file_load(
    cur: psycopg.Cursor[Any],
    source_file: str,
    batch_id: int | None,
    digest: str,
    row_count: int,
    loaded_at: datetime,
) -> None:
    cur.execute(
        """
        INSERT INTO ops.file_load (source_file, batch_id, sha256, row_count, loaded_at)
        VALUES (%s, %s, %s, %s, %s)
        ON CONFLICT (source_file) DO UPDATE
        SET batch_id  = EXCLUDED.batch_id,
            sha256    = EXCLUDED.sha256,
            row_count = EXCLUDED.row_count,
            loaded_at = EXCLUDED.loaded_at
        """,
        (source_file, batch_id, digest, row_count, loaded_at),
    )


def _validate_and_hash_file(fpath: pathlib.Path, entry: dict[str, Any], filename: str) -> str:
    if not fpath.exists():
        raise FileNotFoundError(f"Missing data file: {fpath}")
    actual_sha = sha256_file(fpath)
    raw_expected = entry.get("sha256") or entry.get("checksum")
    if raw_expected:
        expected_sha = str(raw_expected).lower()
        if actual_sha != expected_sha:
            raise ValueError(f"SHA-256 mismatch for {filename}: expected {expected_sha}, got {actual_sha}")
    return actual_sha


def _verify_expected_count(
    manifest: dict[str, Any],
    entry: dict[str, Any],
    filename: str,
    batch_id: int | None,
    actual: int,
) -> None:
    expected = _extract_expected_rows(manifest, entry, filename, batch_id)
    if expected is not None and actual != expected:
        raise ValueError(f"Row count mismatch for {filename}: expected {expected}, got {actual}")


def load_reference_files(
    cur: psycopg.Cursor[Any],
    base: pathlib.Path,
    manifest: dict[str, Any] | None,
    loaded_at: datetime,
    *,
    force: bool = False,
) -> None:
    for filename, table, cols in REF_FILES:
        fpath = base / filename
        if manifest is not None:
            entry = _manifest_entry(manifest, filename)
            actual_sha = _validate_and_hash_file(fpath, entry, filename)
        else:
            entry = {}
            actual_sha = sha256_file(fpath)

        if not force:
            cur.execute("SELECT sha256 FROM ops.file_load WHERE source_file = %s", (filename,))
            existing = cur.fetchone()
            if existing and str(existing[0]).lower() == actual_sha:
                continue

        count = copy_csv_file(cur, fpath, table, cols, None, loaded_at)
        if manifest is not None:
            _verify_expected_count(manifest, entry, filename, None, count)
        _upsert_file_load(cur, filename, None, actual_sha, count, loaded_at)


def run_load(batch_id: int, ds: str | None = None) -> tuple[str, int]:
    if batch_id not in (1, 2, 3):
        raise ValueError(f"batch_id must be 1, 2, or 3; got {batch_id}")

    active_ds = ds or dataset()
    base = data_dir(active_ds)
    manifest = parse_manifest(base)
    now_utc = datetime.now(timezone.utc)

    batch_specs: list[tuple[str, str, str, list[str]]] = [
        (
            f"pos_batch_0{batch_id}.csv.gz",
            "raw.pos_sales",
            "csv",
            [
                "line_id",
                "order_id",
                "order_ts",
                "customer_id",
                "product_id",
                "store_id",
                "quantity",
                "unit_price_minor",
                "unit_discount_minor",
                "unit_cost_minor",
            ],
        ),
        (
            f"online_batch_0{batch_id}.jsonl.gz",
            "raw.online_sales",
            "jsonl",
            [],
        ),
        (
            f"returns_batch_0{batch_id}.csv.gz",
            "raw.returns",
            "csv",
            [
                "return_id",
                "line_id",
                "return_ts",
                "quantity",
            ],
        ),
    ]

    batch_digests: dict[str, tuple[pathlib.Path, dict[str, Any], str]] = {}
    for filename, _, _, _ in batch_specs:
        fpath = base / filename
        entry = _manifest_entry(manifest, filename)
        digest = _validate_and_hash_file(fpath, entry, filename)
        batch_digests[filename] = (fpath, entry, digest)

    total_rows = 0
    with connect(active_ds) as conn:
        with conn.cursor() as cur:
            if batch_id > 1:
                cur.execute("SELECT COUNT(*) FROM ops.file_load WHERE batch_id = %s", (batch_id - 1,))
                row = cur.fetchone()
                prev_count = row[0] if row else 0
                if prev_count < len(batch_specs):
                    raise RuntimeError(
                        f"Cannot load batch {batch_id}: batch {batch_id - 1} has only {prev_count}/{len(batch_specs)} files loaded."
                    )

            load_reference_files(cur, base, manifest, now_utc, force=False)

            for filename, table, fmt, cols in batch_specs:
                fpath, entry, actual_sha = batch_digests[filename]
                count = (
                    copy_csv_file(cur, fpath, table, cols, batch_id, now_utc)
                    if fmt == "csv"
                    else copy_jsonl_file(cur, fpath, table, batch_id, now_utc)
                )
                _verify_expected_count(manifest, entry, filename, batch_id, count)
                _upsert_file_load(cur, filename, batch_id, actual_sha, count, now_utc)
                total_rows += count

        conn.commit()

    return active_ds, total_rows
