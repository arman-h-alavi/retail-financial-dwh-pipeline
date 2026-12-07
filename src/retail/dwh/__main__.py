"""CLI entry point: python -m retail.dwh init | load --batch N."""

from __future__ import annotations

import argparse
import logging
import sys

from retail.common import emit_summary

from .loader import init_dwh, load_batch


def _build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="python -m retail.dwh",
        description="Initialize and load the retail DWH Star Schema.",
    )
    sub = parser.add_subparsers(dest="command", required=True)
    sub.add_parser("init", help="Create dwh.* tables and seed dwh.dim_date.")

    load_p = sub.add_parser("load", help="Load a single batch from oltp.* to dwh.*.")
    load_p.add_argument(
        "--batch",
        type=int,
        required=True,
        choices=(1, 2, 3),
        help="Batch number to load (1, 2, or 3).",
    )
    return parser


def main(argv: list[str] | None = None) -> int:
    # Logs go to stderr so the LAST line of stdout is purely the JSON summary
    logging.basicConfig(
        stream=sys.stderr,
        level=logging.INFO,
        format="%(asctime)s %(levelname)s %(name)s: %(message)s",
    )
    args = _build_parser().parse_args(argv)

    try:
        if args.command == "init":
            init_dwh()
            return 0

        if args.command == "load":
            metrics = load_batch(args.batch)
            emit_summary(
                "transform",
                args.batch,
                rows_in=metrics["rows_in"],
                rows_valid=metrics["rows_valid"],
                rows_rejected=metrics["rows_rejected"],
                rows_duplicate=metrics["rows_duplicate"],
            )
            return 0
    except Exception as exc:
        logging.getLogger(__name__).error("dwh %s failed: %s", args.command, exc)
        return 1

    return 1


if __name__ == "__main__":
    raise SystemExit(main())
