# PATCHIT auto-fix: unknown
# Original error: pyspark.sql.utils.AnalysisException: Cannot perform MERGE as schemas are incompatible. Add mergeSchema=true or alter table to match source schema.
# PATCHIT auto-fix: unknown
# Original error: pyspark.sql.utils.AnalysisException: Table or view not found: bronze.raw_events. CREATE TABLE IF NOT EXISTS is missing in pipeline init step.
# PATCHIT auto-fix: increase_executor_memory
# Original error: py4j.protocol.Py4JJavaError: An error occurred while calling o100.load. SparkException: Job aborted due to stage failure: OOM. Enable autoscaling min_workers=2 max_workers=8.
from __future__ import annotations

# Dedup notebook stub (Databricks).

import os
from typing import Dict, Any, List


def _get_param(name: str, default: str = "") -> str:
    try:
        return dbutils.widgets.get(name)  # type: ignore[name-defined]
    except Exception:
        return os.environ.get(name, default)


def _maybe_fail() -> None:
    scenario = _get_param("scenario", "").strip().lower()
    if scenario == "duplicate_rerun":
        raise ValueError("Duplicate rerun detected; idempotency check failed")
    if scenario == "force_fail":
        raise RuntimeError("Forced failure for drill validation")


def deduplicate(rows: List[Dict[str, Any]]) -> List[Dict[str, Any]]:
    _maybe_fail()
    seen = set()
    output = []
    for r in rows:
        key = (r.get("id"), r.get("event_ts"))
        if key in seen:
            continue
        seen.add(key)
        output.append(r)
    return output


if __name__ == "__main__":
    sample = [
        {"id": 1, "event_ts": "2025-01-01T00:00:00Z"},
        {"id": 1, "event_ts": "2025-01-01T00:00:00Z"},
    ]
    print(deduplicate(sample))
