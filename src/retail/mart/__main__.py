"""CLI: python -m retail.mart {init|refresh}"""

from __future__ import annotations

import argparse
import logging

from retail.mart.refresh import init_mart, refresh_mart


def main() -> None:
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s: %(message)s")
    parser = argparse.ArgumentParser(description="Retail mart layer (materialized views).")
    parser.add_argument("command", choices=["init", "refresh"])
    args = parser.parse_args()
    if args.command == "init":
        init_mart()
    else:
        refresh_mart()


if __name__ == "__main__":
    main()
