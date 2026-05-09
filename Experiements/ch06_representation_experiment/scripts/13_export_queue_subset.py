#!/usr/bin/env python3
"""Export a filtered queue subset from the corpus readiness report."""

from __future__ import annotations

import argparse
import csv
from pathlib import Path

from _toolchain import ROOT


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser()
    parser.add_argument(
        "--readiness-file",
        default=str(ROOT / "manifests" / "corpus_readiness.csv"),
    )
    parser.add_argument(
        "--output-file",
        default=str(ROOT / "manifests" / "queue_subset.csv"),
    )
    parser.add_argument("--annotation-status", action="append", default=[])
    parser.add_argument("--pipeline-id", action="append", default=[])
    parser.add_argument("--include-not-ready", action="store_true")
    return parser.parse_args()


def main() -> None:
    args = parse_args()
    readiness_path = Path(args.readiness_file)
    output_path = Path(args.output_file)

    if not readiness_path.exists():
        raise SystemExit(f"Readiness report not found: {readiness_path}")

    with readiness_path.open(newline="", encoding="utf-8") as handle:
        rows = list(csv.DictReader(handle))

    annotation_statuses = set(args.annotation_status)
    pipeline_ids = set(args.pipeline_id)

    selected: list[dict[str, str]] = []
    for row in rows:
        if annotation_statuses and row.get("annotation_status") not in annotation_statuses:
            continue
        if pipeline_ids and row.get("pipeline_id") not in pipeline_ids:
            continue
        if not args.include_not_ready and row.get("ready_for_extraction") != "yes":
            continue
        selected.append(row)

    if not selected:
        raise SystemExit("No readiness rows matched the requested filters.")

    output_path.parent.mkdir(parents=True, exist_ok=True)
    with output_path.open("w", newline="", encoding="utf-8") as handle:
        writer = csv.DictWriter(handle, fieldnames=list(selected[0].keys()))
        writer.writeheader()
        writer.writerows(selected)

    print(f"Wrote {len(selected)} queue rows to {output_path}")


if __name__ == "__main__":
    main()
