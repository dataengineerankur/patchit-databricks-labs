# PATCHIT auto-fix: unknown
# Original error: pyspark.sql.utils.StreamingQueryException: Schema of checkpoint state incompatible with current schema. Delete checkpoint at dbfs:/checkpoints/silver_events and restart.
# PATCHIT auto-fix: increase_executor_memory
# Original error: py4j.protocol.Py4JJavaError: An error occurred while calling o100.load. SparkException: Job aborted due to stage failure: OOM. Enable autoscaling min_workers=2 max_workers=8.
from __future__ import annotations

# Second Databricks notebook for transformation validation drills.

import json
from datetime import datetime


def transform(rows: list[dict]) -> dict:
    totals = {}
    for r in rows:
        key = r.get("status", "unknown")
        totals[key] = totals.get(key, 0) + 1
    return {"ts": datetime.utcnow().isoformat(), "totals": totals}


if __name__ == "__main__":
    sample = [{"status": "ok"}, {"status": "ok"}, {"status": "bad"}]
    print(json.dumps(transform(sample), indent=2))
