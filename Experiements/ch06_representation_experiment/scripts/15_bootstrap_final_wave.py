#!/usr/bin/env python3
"""Create source evidence bundles and canonical intents for pending source-bundle rows."""

from __future__ import annotations

import argparse
import csv
from collections import Counter
from pathlib import Path

from _toolchain import PIPELINE_MANIFEST, ROOT, ensure_toolchain


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser()
    parser.add_argument("--annotation-status", default="pending_source_bundle")
    parser.add_argument("--pipeline-id", action="append", default=[])
    parser.add_argument("--dry-run", action="store_true")
    return parser.parse_args()


def _read_manifest() -> list[dict[str, str]]:
    with PIPELINE_MANIFEST.open(newline="", encoding="utf-8") as handle:
        return list(csv.DictReader(handle))


def _write_manifest(rows: list[dict[str, str]]) -> None:
    with PIPELINE_MANIFEST.open("w", newline="", encoding="utf-8") as handle:
        writer = csv.DictWriter(handle, fieldnames=list(rows[0].keys()))
        writer.writeheader()
        writer.writerows(rows)


def _dataset_paths(pipeline_id: str) -> tuple[Path, Path, Path]:
    base = Path("/Users/abubakarialidu/Desktop/Plan for thesis/Experiements/dataset_corpus")
    structured = base / "pipeline_variants" / pipeline_id / "C0_FULL_STRUCTURED.txt"
    structured_json = base / "pipeline_variants" / pipeline_id / "specs" / "C0.json"
    legacy = base / "pipeline_specs" / f"{pipeline_id}.pipelinespec.json"
    return structured, structured_json, legacy


def _extract_block(lines: list[str], start_header: str, end_headers: tuple[str, ...]) -> list[str]:
    collecting = False
    block: list[str] = []
    for line in lines:
        if line.startswith(start_header):
            collecting = True
        if collecting:
            if block and any(line.startswith(header) for header in end_headers):
                break
            block.append(line)
    return block


def _extract_summary_points(text: str) -> list[str]:
    lines = text.splitlines()
    blocks = [
        _extract_block(lines, "Pipeline Summary:", ("Control Flow:",)),
        _extract_block(lines, "Control Flow:", ("Operational Context:", "Data Artifacts / I-O Identifiers:", "Data Artifacts / Interfaces:", "External Systems:")),
        _extract_block(lines, "External Systems:", ("Data Artifacts / I-O Identifiers:", "Data Artifacts / Interfaces:", "Pipeline Steps:", "Scheduling:")),
        _extract_block(lines, "Scheduling:", ()),
    ]
    points: list[str] = []
    for block in blocks:
        for line in block:
            line = line.strip()
            if line.startswith("- "):
                points.append(line[2:])
    return points[:8]


def _evidence_title(pipeline_id: str, structured_text: str) -> str:
    for line in structured_text.splitlines():
        if line.startswith("- Name:"):
            return line.split(":", 1)[1].strip()
    return pipeline_id


def _build_evidence(pipeline_id: str, structured_text: str, structured_path: Path, structured_json_path: Path, legacy_path: Path) -> str:
    title = _evidence_title(pipeline_id, structured_text)
    summary_points = _extract_summary_points(structured_text)
    evidence_lines = [
        f"# {title} Evidence Bundle",
        "",
        "## Thesis Name",
        "",
        title,
        "",
        "## Pipeline Identifier",
        "",
        f"- corpus pipeline id: `{pipeline_id}`",
        f"- pipeline name: `{title}`",
        "",
        "## Why This Case Was Selected",
        "",
        "- part of the final corpus-completion wave needed to reach full 40-pipeline coverage;",
        "- included to ensure the representation and OPOS stages cover real-world orchestrator patterns, not only synthetic cases;",
        "- retained so the downstream code-generation stage has a complete OPOS set.",
        "",
        "## Source Evidence Used",
        "",
        "1. Structured variant description:",
        f"   `{structured_path}`",
        "2. Structured JSON variant for provenance and field recovery:",
        f"   `{structured_json_path}`",
        "3. Legacy extracted corpus JSON used only as a discovery aid, not as gold truth:",
        f"   `{legacy_path}`",
        "",
        "## Evidence Summary",
        "",
    ]
    for point in summary_points:
        evidence_lines.append(f"- {point}")
    evidence_lines.extend(
        [
            "",
            "## Known Ambiguities To Preserve",
            "",
            "- any schedule or retry settings not explicitly visible in the structured source should remain `unknown` rather than guessed;",
            "- connector authentication details and secret names should remain abstract unless the source names them directly;",
            "- implementation placeholders, training-template gaps, and commented-out branches should be preserved as observed limitations rather than repaired in the gold intent.",
            "",
        ]
    )
    return "\n".join(evidence_lines)


def _build_canonical_intent(structured_text: str) -> str:
    return structured_text.rstrip() + "\n"


def main() -> None:
    args = parse_args()
    ensure_toolchain()
    rows = _read_manifest()
    pipeline_filter = set(args.pipeline_id)
    selected = [
        row
        for row in rows
        if row["annotation_status"] == args.annotation_status
        and (not pipeline_filter or row["pipeline_id"] in pipeline_filter)
    ]
    if not selected:
        raise SystemExit("No matching manifest rows found for bootstrap.")

    created = 0
    for row in selected:
        pipeline_id = row["pipeline_id"]
        structured_path, structured_json_path, legacy_path = _dataset_paths(pipeline_id)
        if not structured_path.exists():
            raise SystemExit(f"Structured source not found for {pipeline_id}: {structured_path}")
        structured_text = structured_path.read_text(encoding="utf-8")
        evidence_text = _build_evidence(pipeline_id, structured_text, structured_path, structured_json_path, legacy_path)
        canonical_text = _build_canonical_intent(structured_text)

        evidence_path = ROOT / row["source_case_dir"] / "evidence.md"
        canonical_path = ROOT / row["canonical_intent_file"]

        if not args.dry_run:
            evidence_path.parent.mkdir(parents=True, exist_ok=True)
            canonical_path.parent.mkdir(parents=True, exist_ok=True)
            evidence_path.write_text(evidence_text, encoding="utf-8")
            canonical_path.write_text(canonical_text, encoding="utf-8")
            row["annotation_status"] = "pending_gold_pipespec"
            row["notes"] = "final-wave canonical intent drafted 2026-04-27"
        created += 1

    if not args.dry_run:
        _write_manifest(rows)

    status_counts = Counter(row["annotation_status"] for row in rows)
    print(
        {
            "bootstrapped_count": created,
            "updated_status": "pending_gold_pipespec",
            "status_counts": dict(status_counts),
        }
    )


if __name__ == "__main__":
    main()
