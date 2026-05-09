#!/usr/bin/env python3
"""Score PipeSpec preservation for any scoring-ready subset of the corpus."""

from __future__ import annotations

import argparse

from _toolchain import ROOT, ensure_toolchain, load_run_matrix
from _preservation import (
    best_row_for_pipeline,
    candidate_path,
    score_pipeline,
    scoring_ready_manifest_rows,
    write_preservation_outputs,
)


DEFAULT_MODEL_ID = "gpt_oss_120b"


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser()
    parser.add_argument("--model-id", default=DEFAULT_MODEL_ID)
    parser.add_argument("--run-id", help="Restrict scoring to one run id.")
    parser.add_argument(
        "--scope",
        default="ready",
        choices=["pilot", "accepted", "ready"],
        help="Which manifest subset to score.",
    )
    parser.add_argument(
        "--output-prefix",
        default="preservation",
        help="Prefix for JSON/CSV/Markdown outputs under results/metrics.",
    )
    return parser.parse_args()


def main() -> None:
    args = parse_args()
    ensure_toolchain()
    run_rows = load_run_matrix()

    results = []
    missing = []

    for manifest_row in scoring_ready_manifest_rows(args.scope):
        pipeline_id = manifest_row["pipeline_id"]
        gold_path = ROOT / manifest_row["gold_pipespec_file"]
        row = best_row_for_pipeline(run_rows, pipeline_id, args.model_id, args.run_id)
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
        output_prefix=args.output_prefix,
        model_id=args.model_id,
        scope=args.scope,
        results=results,
        missing=missing,
    )
    print(
        "Wrote preservation metrics for "
        f"{len(results)} pipelines; missing predictions for {len(missing)} pipelines"
    )


if __name__ == "__main__":
    main()
