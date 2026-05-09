#!/usr/bin/env python3
"""Run adapter-based portability checks on compiled OPOS documents."""

from __future__ import annotations

import argparse
import json
from pathlib import Path

from opos_validator.adapters import get_default_adapters

from _toolchain import (
    ROOT,
    ensure_toolchain,
    load_run_matrix,
    load_study_config,
    read_json,
    run_dir,
)


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser()
    parser.add_argument("--pipeline-id")
    parser.add_argument("--model-id")
    parser.add_argument("--run-id")
    return parser.parse_args()


def main() -> None:
    args = parse_args()
    ensure_toolchain()
    config = load_study_config()
    targets = config.get("portability_targets", {}).get("required", []) + config.get("portability_targets", {}).get("optional", [])
    adapters = {adapter.capability().target: adapter for adapter in get_default_adapters()}
    rows = load_run_matrix()
    evaluated = 0

    for row in rows:
        if args.pipeline_id and row["pipeline_id"] != args.pipeline_id:
            continue
        if args.model_id and row["model_id"] != args.model_id:
            continue
        if args.run_id and row["run_id"] != args.run_id:
            continue
        opos_output = row.get("opos_output_file", "").strip()
        if not opos_output:
            continue
        opos_path = Path(opos_output)
        if not opos_path.exists() or not opos_path.is_file():
            continue
        opos_doc = read_json(opos_path)
        work_dir = run_dir(row["pipeline_id"], row["model_id"], row["run_id"])
        portability_dir = work_dir / "portability"
        portability_dir.mkdir(parents=True, exist_ok=True)

        for target in targets:
            report_path = portability_dir / f"{target}.projection.json"
            if target not in adapters:
                payload = {"target": target, "status": "adapter_missing"}
            else:
                adapter = adapters[target]
                try:
                    result = adapter.project(opos_doc)
                    payload = {
                        "target": target,
                        "status": "ok",
                        "artifact_type": result.artifact_type,
                        "content": result.content,
                    }
                except Exception as exc:  # noqa: BLE001
                    payload = {"target": target, "status": "projection_failed", "error": str(exc)}
            report_path.write_text(json.dumps(payload, indent=2, sort_keys=True) + "\n", encoding="utf-8")
            evaluated += 1

    print(f"Wrote {evaluated} portability reports under {ROOT / 'results'}")


if __name__ == "__main__":
    main()
