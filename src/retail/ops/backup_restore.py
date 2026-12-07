"""Back up retail_dev, restore it to a temporary database and verify the copy."""

import argparse
import signal
import subprocess
import sys
import tempfile
import time
from datetime import datetime, timezone
from pathlib import Path

import psycopg

from retail.ops.common_api import connect
from retail.ops.pgtools import drop_database, require_matching_clients
from retail.ops.snapshot import compare, kpis, save, table_counts

SOURCE = "retail_dev"
RESTORED = "retail_restore"
OUTPUTS = ("source_counts.txt", "restored_counts.txt", "source_kpis.txt", "restored_kpis.txt",
           "table_counts.diff", "kpis.diff", "summary.txt")


def counts(conn) -> str:
    listing = table_counts(conn)
    if not listing:
        raise ValueError("No project tables found to verify")
    return listing


def _drop_restored(check: bool) -> bool:
    # drop_database ends autovacuum and the sessions of this role, not those of other roles or of a superuser.
    report = drop_database(RESTORED)
    if report:
        hint = (f"Could not drop {RESTORED} (see the dropdb errors above). This role cannot end sessions of other "
                f"roles or of a superuser on it: close them, or have a superuser run: dropdb --force {RESTORED}")
        print(report + hint, file=sys.stderr)
        if check:
            raise RuntimeError(hint)
    return report is None


def _drill(evidence: Path, mock: bool, replace_existing: bool, facts: dict) -> None:
    source_counts = evidence / "source_counts.txt"
    restored_counts = evidence / "restored_counts.txt"
    source_kpis = evidence / "source_kpis.txt"
    restored_kpis = evidence / "restored_kpis.txt"

    with tempfile.TemporaryDirectory(prefix="retail-backup-") as tmp:
        dump = Path(tmp) / "retail_dev.dump"
        with connect("dev") as source:
            facts["server_version"] = source.execute("SHOW server_version").fetchone()[0]
            versions = require_matching_clients(source, ("pg_dump", "pg_restore"))
            facts.update({f"{tool}_version": version for tool, version in versions.items()})
            if source.execute("SELECT 1 FROM pg_database WHERE datname = %s", (RESTORED,)).fetchone():
                if not replace_existing:
                    raise RuntimeError(f"Database {RESTORED} already exists, probably left by an interrupted run. "
                                       f"Rerun with --replace-existing or remove it with: dropdb {RESTORED} (add "
                                       "--force while sessions of this role are connected to it)")
                _drop_restored(check=True)
            if not mock and not source.execute("SELECT EXISTS (SELECT 1 FROM dwh.fact_sales)").fetchone()[0]:
                raise RuntimeError(f"{SOURCE} has no rows in dwh.fact_sales; load the three batches before the drill")

            # The first transaction also holds the SET TIME ZONE issued by the common connection.
            source.commit()
            source.execute("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ READ ONLY")
            exported = source.execute("SELECT pg_export_snapshot()").fetchone()[0]
            started = time.monotonic()
            subprocess.run(["pg_dump", "-Fc", f"--snapshot={exported}", "-f", str(dump), SOURCE], check=True)
            facts["backup_seconds"] = f"{time.monotonic() - started:.3f}"
            facts["dump_bytes"] = dump.stat().st_size
            listing = counts(source)
            save(source_counts, listing)
            save(source_kpis, kpis(SOURCE, mock, exported))
        facts["tables_compared"] = listing.count("\n")
        facts["rows_compared"] = sum(int(line.rsplit("|", 1)[1]) for line in listing.splitlines())

        subprocess.run(["createdb", "-T", "template0", RESTORED], check=True)
        try:
            started = time.monotonic()
            subprocess.run(["pg_restore", "--exit-on-error", "--single-transaction", "-d", RESTORED, str(dump)],
                           check=True)
            facts["restore_seconds"] = f"{time.monotonic() - started:.3f}"
            with psycopg.connect(dbname=RESTORED) as restored:
                save(restored_counts, counts(restored))
            save(restored_kpis, kpis(RESTORED, mock))
            facts["table_counts"] = compare(source_counts, restored_counts, evidence / "table_counts.diff")
            facts["kpis"] = compare(source_kpis, restored_kpis, evidence / "kpis.diff")
        except BaseException:
            _drop_restored(check=False)  # Keep the original error; a failed cleanup is only reported.
            raise
        _drop_restored(check=True)
        facts["temporary_database_dropped"] = "yes"


def backup_restore(evidence: Path, mock: bool, replace_existing: bool = False) -> None:
    evidence.mkdir(parents=True, exist_ok=True)
    for name in OUTPUTS:
        (evidence / name).unlink(missing_ok=True)  # A failed run must not sit next to an older passing summary.
    facts = {"mode": "mock" if mock else "team", "source": SOURCE, "restored": RESTORED,
             "captured_at_utc": datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")}
    try:
        _drill(evidence, mock, replace_existing, facts)
    except BaseException as exc:
        facts = {"result": "FAILED", **facts, "error": " ".join(f"{type(exc).__name__}: {exc}".split())}
        raise
    else:
        facts = {"result": "PASSED", **facts}
    finally:
        details = "".join(f"{key}={value}\n" for key, value in facts.items())
        save(evidence / "summary.txt", details)
        print(details, end="")


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--mock", action="store_true", help="Compare the stage double's synthetic KPIs")
    parser.add_argument("--evidence", type=Path)
    parser.add_argument("--replace-existing", action="store_true",
                        help=f"Drop a {RESTORED} database left behind by an interrupted run")
    args = parser.parse_args()
    # Turn SIGTERM into a normal exit so that the temporary database and dump are cleaned up.
    signal.signal(signal.SIGTERM, lambda signum, _frame: sys.exit(128 + signum))
    evidence = args.evidence or Path("docs/evidence/backup") / ("mock" if args.mock else "team")
    backup_restore(evidence, args.mock, args.replace_existing)


if __name__ == "__main__":
    main()
