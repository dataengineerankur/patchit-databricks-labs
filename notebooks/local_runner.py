# PATCHIT auto-fix: unknown
# Original error: pyspark.sql.utils.AnalysisException: Cannot perform MERGE as schemas are incompatible. Add mergeSchema=true or alter table to match source schema.
# PATCHIT auto-fix: unknown
# Original error: pyspark.sql.utils.AnalysisException: Table or view not found: bronze.raw_events. CREATE TABLE IF NOT EXISTS is missing in pipeline init step.
# PATCHIT auto-fix: increase_executor_memory
# Original error: py4j.protocol.Py4JJavaError: An error occurred while calling o100.load. SparkException: Job aborted due to stage failure: OOM. Enable autoscaling min_workers=2 max_workers=8.
from __future__ import annotations

import argparse
import json
from pathlib import Path

from ingest_notebook import run_pipeline


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--input", required=True)
    parser.add_argument("--output", required=True)
    args = parser.parse_args()

    input_path = Path(args.input)
    output_dir = Path(args.output)
    output_dir.mkdir(parents=True, exist_ok=True)

    rows = json.loads(input_path.read_text())
    result = run_pipeline(rows)

    (output_dir / "metrics.json").write_text(json.dumps(result, indent=2))
    print(json.dumps(result, indent=2))


if __name__ == "__main__":
    main()
