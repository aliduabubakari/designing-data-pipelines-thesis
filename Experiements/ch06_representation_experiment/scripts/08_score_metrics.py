#!/usr/bin/env python3
"""Produce a lightweight summary over the generated run matrix and reports."""

from __future__ import annotations

from collections import Counter
from pathlib import Path

from _toolchain import ROOT, ensure_toolchain, load_run_matrix, write_json


def main() -> None:
    ensure_toolchain()
    rows = load_run_matrix()
    metrics_dir = ROOT / "results" / "metrics"
    metrics_dir.mkdir(parents=True, exist_ok=True)
    status_counts = Counter(row["status"] for row in rows)
    per_model = {}
    for row in rows:
        per_model.setdefault(row["model_id"], Counter())
        per_model[row["model_id"]][row["status"]] += 1
    payload = {
        "run_count": len(rows),
        "status_counts": dict(sorted(status_counts.items())),
        "per_model_status_counts": {
            model_id: dict(sorted(counter.items()))
            for model_id, counter in sorted(per_model.items())
        },
    }
    write_json(metrics_dir / "summary.json", payload)
    print(f"Wrote metrics summary to {metrics_dir / 'summary.json'}")


if __name__ == "__main__":
    main()
