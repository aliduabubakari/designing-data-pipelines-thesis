#!/usr/bin/env python3
"""Promote successful run outputs into the accepted gold corpus."""

from __future__ import annotations

import argparse
import csv
import shutil
from pathlib import Path

from _toolchain import PIPELINE_MANIFEST, ROOT, load_manifest, load_run_matrix


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser()
    parser.add_argument("--model-id", default="gpt_oss_120b")
    parser.add_argument("--run-id", required=True)
    parser.add_argument("--require-status", default="opos_valid")
    parser.add_argument("--current-status", action="append", default=[])
    parser.add_argument("--pipeline-id", action="append", default=[])
    parser.add_argument("--new-status", default="accepted_gold")
    parser.add_argument("--note-suffix", default="")
    parser.add_argument("--dry-run", action="store_true")
    return parser.parse_args()


def _write_manifest(rows: list[dict[str, str]]) -> None:
    fieldnames = list(rows[0].keys())
    with PIPELINE_MANIFEST.open("w", newline="", encoding="utf-8") as handle:
        writer = csv.DictWriter(handle, fieldnames=fieldnames)
        writer.writeheader()
        writer.writerows(rows)


def main() -> None:
    args = parse_args()
    manifest_rows = load_manifest()
    run_rows = load_run_matrix()
    current_statuses = set(args.current_status)
    pipeline_ids = set(args.pipeline_id)

    by_pipeline = {
        row["pipeline_id"]: row
        for row in run_rows
        if row.get("model_id") == args.model_id and row.get("run_id") == args.run_id
    }

    promoted = 0
    for manifest_row in manifest_rows:
        pipeline_id = manifest_row["pipeline_id"]
        if current_statuses and manifest_row.get("annotation_status") not in current_statuses:
            continue
        if pipeline_ids and pipeline_id not in pipeline_ids:
            continue

        run_row = by_pipeline.get(pipeline_id)
        if not run_row or run_row.get("status") != args.require_status:
            continue

        pipespec_rel = run_row.get("repaired_output_file") or run_row.get("raw_output_file")
        opos_rel = run_row.get("opos_output_file")
        if not pipespec_rel or not opos_rel:
            continue

        pipespec_src = ROOT / pipespec_rel
        opos_src = ROOT / opos_rel
        pipespec_dst = ROOT / manifest_row["gold_pipespec_file"]
        opos_dst = ROOT / manifest_row["gold_opos_file"]
        if not pipespec_src.exists() or not opos_src.exists():
            continue

        promoted += 1
        if not args.dry_run:
            pipespec_dst.parent.mkdir(parents=True, exist_ok=True)
            opos_dst.parent.mkdir(parents=True, exist_ok=True)
            shutil.copy2(pipespec_src, pipespec_dst)
            shutil.copy2(opos_src, opos_dst)
            manifest_row["annotation_status"] = args.new_status
            note = f"promoted from {args.run_id}/{args.model_id}"
            if args.note_suffix:
                note = f"{note}; {args.note_suffix}"
            manifest_row["notes"] = note

    if promoted == 0:
        raise SystemExit("No matching successful runs were eligible for promotion.")

    if not args.dry_run:
        _write_manifest(manifest_rows)

    action = "Would promote" if args.dry_run else "Promoted"
    print(f"{action} {promoted} pipelines to {args.new_status}")


if __name__ == "__main__":
    main()
