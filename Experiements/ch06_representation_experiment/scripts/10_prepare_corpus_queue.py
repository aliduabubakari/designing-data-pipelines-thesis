#!/usr/bin/env python3
"""Audit corpus readiness and scaffold a queue for the 40-pipeline run."""

from __future__ import annotations

import argparse
import csv
from collections import Counter
from pathlib import Path

from _toolchain import PIPELINE_MANIFEST, ROOT, ensure_toolchain, load_manifest, print_json


QUEUE_FIELDS = [
    "pipeline_id",
    "source_family",
    "canonical_intent_file",
    "gold_pipespec_file",
    "gold_opos_file",
    "ready_for_extraction",
    "ready_for_scoring",
]


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser()
    parser.add_argument(
        "--include-pilots",
        action="store_true",
        help="Include pilot-complete pipelines in the corpus queue output.",
    )
    return parser.parse_args()


def _exists(rel_path: str) -> bool:
    return (ROOT / rel_path).exists()


def main() -> None:
    args = parse_args()
    ensure_toolchain()
    rows = load_manifest()

    readiness_rows: list[dict[str, str]] = []
    queue_rows: list[dict[str, str]] = []
    status_counts = Counter()
    missing_counts = Counter()

    for row in rows:
        source_exists = _exists(row["source_case_dir"])
        canonical_exists = _exists(row["canonical_intent_file"])
        gold_pipespec_exists = _exists(row["gold_pipespec_file"])
        gold_opos_exists = _exists(row["gold_opos_file"])

        ready_for_extraction = canonical_exists
        ready_for_scoring = canonical_exists and gold_pipespec_exists and gold_opos_exists

        missing = []
        if not source_exists:
            missing.append("source_case")
        if not canonical_exists:
            missing.append("canonical_intent")
        if not gold_pipespec_exists:
            missing.append("gold_pipespec")
        if not gold_opos_exists:
            missing.append("gold_opos")

        readiness = {
            "pipeline_id": row["pipeline_id"],
            "annotation_status": row["annotation_status"],
            "source_family": row["source_family"],
            "source_case_exists": "yes" if source_exists else "no",
            "canonical_intent_exists": "yes" if canonical_exists else "no",
            "gold_pipespec_exists": "yes" if gold_pipespec_exists else "no",
            "gold_opos_exists": "yes" if gold_opos_exists else "no",
            "ready_for_extraction": "yes" if ready_for_extraction else "no",
            "ready_for_scoring": "yes" if ready_for_scoring else "no",
            "missing_artifacts": ";".join(missing),
        }
        readiness_rows.append(readiness)
        status_counts[row["annotation_status"]] += 1
        for item in missing:
            missing_counts[item] += 1

        if ready_for_extraction and (args.include_pilots or row["annotation_status"] != "pilot_complete"):
            queue_rows.append(
                {
                    "pipeline_id": row["pipeline_id"],
                    "source_family": row["source_family"],
                    "canonical_intent_file": row["canonical_intent_file"],
                    "gold_pipespec_file": row["gold_pipespec_file"],
                    "gold_opos_file": row["gold_opos_file"],
                    "ready_for_extraction": "yes",
                    "ready_for_scoring": "yes" if ready_for_scoring else "no",
                }
            )

    manifests_dir = ROOT / "manifests"
    manifests_dir.mkdir(parents=True, exist_ok=True)

    readiness_path = manifests_dir / "corpus_readiness.csv"
    with readiness_path.open("w", newline="", encoding="utf-8") as handle:
        writer = csv.DictWriter(handle, fieldnames=list(readiness_rows[0].keys()))
        writer.writeheader()
        writer.writerows(readiness_rows)

    queue_path = manifests_dir / "corpus_run_queue.csv"
    with queue_path.open("w", newline="", encoding="utf-8") as handle:
        writer = csv.DictWriter(handle, fieldnames=QUEUE_FIELDS)
        writer.writeheader()
        writer.writerows(queue_rows)

    print_json(
        {
            "manifest_path": str(PIPELINE_MANIFEST),
            "pipeline_count": len(rows),
            "status_counts": dict(sorted(status_counts.items())),
            "missing_artifact_counts": dict(sorted(missing_counts.items())),
            "ready_for_extraction_count": sum(1 for row in readiness_rows if row["ready_for_extraction"] == "yes"),
            "ready_for_scoring_count": sum(1 for row in readiness_rows if row["ready_for_scoring"] == "yes"),
            "queue_count": len(queue_rows),
            "readiness_report": str(readiness_path),
            "queue_report": str(queue_path),
        }
    )


if __name__ == "__main__":
    main()
