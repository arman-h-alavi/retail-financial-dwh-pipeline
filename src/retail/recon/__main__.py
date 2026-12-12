import argparse

from retail.recon.runner import run_reconciliation


def main() -> None:
    parser = argparse.ArgumentParser(
        prog="python -m retail.recon",
        description="Independent SQL reconciliation (raw.* vs dwh.*).",
    )
    sub = parser.add_subparsers(dest="command", required=True)

    run_p = sub.add_parser("run", help="Run reconciliation up to a batch")
    run_p.add_argument("--batch", type=int, required=True, help="Reconcile batches 1..N")

    args = parser.parse_args()

    if args.command == "run":
        run_reconciliation(batch_id=args.batch)


if __name__ == "__main__":
    main()
