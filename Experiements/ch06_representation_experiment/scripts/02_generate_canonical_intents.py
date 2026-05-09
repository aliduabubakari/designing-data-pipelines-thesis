#!/usr/bin/env python3
"""Report canonical-intent coverage and pending authoring work."""

import csv
from pathlib import Path

from _toolchain import ROOT, PIPELINE_MANIFEST, ensure_toolchain, print_json


def main() -> None:
    ensure_toolchain()
    with PIPELINE_MANIFEST.open(newline="", encoding="utf-8") as handle:
        rows = list(csv.DictReader(handle))
    canonical_root = ROOT / "data" / "dataset_input" / "canonical_intents"
    existing = sorted(
        path.name
        for path in canonical_root.glob("*.md")
        if path.name != "README.md"
    )
    missing = [
        row["pipeline_id"]
        for row in rows
        if not Path(ROOT / row["canonical_intent_file"]).exists()
    ]
    print_json(
        {
            "canonical_intent_root": str(canonical_root),
            "existing_count": len(existing),
            "missing_count": len(missing),
            "missing_pipeline_ids": missing,
        }
    )


if __name__ == "__main__":
    main()
