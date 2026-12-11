import argparse
from retail.recon.runner import run_reconciliation

def main():
    parser = argparse.ArgumentParser(description="Run independent SQL reconciliation.")
    parser.add_argument("--batch", type=int, default=1, help="Batch ID to reconcile")
    args = parser.parse_args()
    
    run_reconciliation(batch_id=args.batch)

if __name__ == "__main__":
    main()
