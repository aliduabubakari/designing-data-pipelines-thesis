#!/usr/bin/env python3
"""Summarize the Chapter 6 pipeline manifest and toolchain readiness."""

import csv
from collections import Counter

from _toolchain import PIPELINE_MANIFEST, ensure_toolchain, print_json


def main() -> None:
    ensure_toolchain()
    if not PIPELINE_MANIFEST.exists():
        raise SystemExit(f"Manifest not found: {PIPELINE_MANIFEST}")
    with PIPELINE_MANIFEST.open(newline="", encoding="utf-8") as handle:
        rows = list(csv.DictReader(handle))
    statuses = Counter(row["annotation_status"] for row in rows)
    families = Counter(row["source_family"] for row in rows)
    print_json(
        {
            "manifest_path": str(PIPELINE_MANIFEST),
            "pipeline_count": len(rows),
            "status_counts": dict(sorted(statuses.items())),
            "source_family_counts": dict(sorted(families.items())),
        }
    )


if __name__ == "__main__":
    main()
