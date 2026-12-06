import json


def emit_summary(stage: str, batch_id: int, **counts: int) -> dict:
    """Print the JSON summary as the LAST stdout line (read by ops.run_stage)."""
    out = {"stage": stage, "batch_id": batch_id, **counts}
    print(json.dumps(out, ensure_ascii=False), flush=True)
    return out
