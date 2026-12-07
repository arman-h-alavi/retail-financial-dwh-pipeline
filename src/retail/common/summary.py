import json
import os


def emit_summary(stage: str, batch_id: int | None, **metrics) -> None:
    """Print ONE single-line JSON as the last stdout line (contract 8.2)."""
    out = {"stage": stage, "dataset": os.getenv("DATASET", "dev"), "batch_id": batch_id,
           "status": "SUCCESS", **metrics}
    print(json.dumps(out, ensure_ascii=False, separators=(",", ":")), flush=True)
