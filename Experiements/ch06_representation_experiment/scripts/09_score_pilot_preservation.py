#!/usr/bin/env python3
"""Score pilot PipeSpec preservation against gold annotations."""

from __future__ import annotations

import argparse
from _toolchain import (
    ROOT,
    ensure_toolchain,
    load_run_matrix,
)
from _preservation import (
    best_row_for_pipeline,
    candidate_path,
    find_manifest_row,
    score_pipeline,
    scoring_ready_manifest_rows,
    write_preservation_outputs,
)


DEFAULT_MODEL_ID = "gpt_oss_120b"


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser()
    parser.add_argument("--model-id", default=DEFAULT_MODEL_ID)
    return parser.parse_args()


def main() -> None:
    args = parse_args()
    ensure_toolchain()
    rows = load_run_matrix()

    results = []
    missing = []

    for manifest_row in scoring_ready_manifest_rows("pilot"):
        pipeline_id = manifest_row["pipeline_id"]
        row = best_row_for_pipeline(rows, pipeline_id, args.model_id)
        gold_path = ROOT / manifest_row["gold_pipespec_file"]
        if row is None:
            missing.append({"pipeline_id": pipeline_id, "reason": "No valid run found"})
            continue
        if not gold_path.exists():
            missing.append({"pipeline_id": pipeline_id, "reason": "Gold PipeSpec file missing"})
            continue

        pred_path = candidate_path(row)
        metrics = score_pipeline(gold_path, pred_path)

        results.append(
            {
                "pipeline_id": pipeline_id,
                "run_id": row["run_id"],
                "prediction_file": str(pred_path),
                "gold_file": str(gold_path),
                **metrics,
            }
        )

    write_preservation_outputs(
        output_prefix="pilot_preservation",
        model_id=args.model_id,
        scope="pilot",
        results=results,
        missing=missing,
    )

    print(f"Wrote pilot preservation metrics for {len(results)} pilot pipelines")


if __name__ == "__main__":
    main()
