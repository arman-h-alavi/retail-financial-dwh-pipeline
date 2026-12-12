"""Helper of run_benchmark.sh.  `row` prints one CSV row, `table` turns raw.csv into a Markdown table.

Sampling format (written by run_benchmark.sh): every tick starts with a line `#tick`, followed by one
`name,cpu%,mem usage / limit` line per running container.  Per tick we SUM the postgres and etl containers,
then report:
  peak_mem_mib = max over ticks of (postgres MiB + etl MiB)        <- whole-system peak, not one container
  avg_cpu_pct  = mean over ticks of (postgres CPU% + etl CPU%)     <- 100 = one full core
Containers that are not running in a tick contribute 0 (docker stats lists only running containers).
"""
import csv
import re
import statistics
import sys
from collections import defaultdict

UNITS = {"KiB": 1 / 1024, "MiB": 1, "GiB": 1024, "kB": 1 / 1024, "MB": 1, "GB": 1024, "B": 1 / 1048576}
WATCHED = ("postgres", "etl")


def mem_mib(text: str) -> float:
    m = re.match(r"\s*([\d.]+)\s*([A-Za-z]+)", text.split("/")[0])
    return float(m.group(1)) * UNITS.get(m.group(2), 1) if m else 0.0


def read_ticks(path):
    """Return a list of (mem_mib_sum, cpu_pct_sum), one per tick that saw a watched container."""
    ticks, cur = [], None
    with open(path) as f:
        for line in f:
            line = line.rstrip("\n")
            if line.startswith("#tick"):
                if cur is not None:
                    ticks.append(cur)
                cur = [0.0, 0.0, False]
                continue
            if cur is None:
                continue
            name, cpu, mem = (line.split(",", 2) + ["", ""])[:3]
            if any(w in name for w in WATCHED):
                cur[2] = True
                cur[0] += mem_mib(mem)
                try:
                    cur[1] += float(cpu.strip().rstrip("%"))
                except ValueError:
                    pass
    if cur is not None:
        ticks.append(cur)
    return [(m, c) for m, c, seen in ticks if seen]


def row(argv):
    ds, variant, rep, t0, t1, stats, db_mib, vol_mib, stage_csv, rows_in = argv
    total = float(t1) - float(t0)
    ticks = read_ticks(stats)
    peak = max((m for m, _ in ticks), default=0.0)
    cpu = statistics.mean(c for _, c in ticks) if ticks else 0.0
    stages = [float(x or 0) for x in (stage_csv.split(",") + ["0"] * 4)[:4]]
    rows = float(rows_in or 0)
    out = [ds, variant, rep, f"{total:.1f}", int(rows), f"{rows / total:.0f}" if total else 0, f"{peak:.0f}",
           f"{cpu:.0f}", db_mib, vol_mib] + [f"{s:.1f}" for s in stages]
    print(",".join(str(x) for x in out))


def table(path):
    groups = defaultdict(list)
    with open(path) as f:
        for r in csv.DictReader(f):
            groups[(r["dataset"], r["variant"])].append(r)
    cols = [("total_s", "total (s)"), ("rows_per_s", "rows/s"), ("peak_mem_mib", "peak mem, postgres+etl (MiB)"),
            ("avg_cpu_pct", "avg CPU, postgres+etl (%)"), ("db_size_mib", "db size (MiB)"), ("volume_mib", "volume (MiB)")]
    print("| dataset | variant | runs | " + " | ".join(c[1] for c in cols) + " |")
    print("|---|---|---|" + "---|" * len(cols))
    for (ds, variant), rs in sorted(groups.items()):
        cells = []
        for key, _ in cols:
            v = sorted(float(r[key]) for r in rs)
            cells.append(f"{statistics.median(v):g} ({v[0]:g}-{v[-1]:g})")
        print(f"| {ds} | {variant} | {len(rs)} | " + " | ".join(cells) + " |")
    print("\nCells are median (min-max). CPU: 100 = one core. Stage times come from the FIRST successful attempt in ops.pipeline_run (raw.csv).")


if __name__ == "__main__":
    cmd, args = sys.argv[1], sys.argv[2:]
    row(args) if cmd == "row" else table(args[0])
