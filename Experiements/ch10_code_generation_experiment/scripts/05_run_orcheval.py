#!/usr/bin/env python3
from __future__ import annotations

import argparse
import os
import sys
import time
from pathlib import Path
from typing import Any

from _common import (
    ORCHEVAL_ROOT,
    RESULTS_ROOT,
    ensure_dir,
    load_env_file,
    read_csv_rows,
    read_json_if_exists,
    slugify,
    utc_now_iso,
    write_csv_rows,
    write_json,
)


sys.path.insert(0, str(ORCHEVAL_ROOT / "src"))
from orcheval.base_evaluator import Orchestrator  # type: ignore  # noqa: E402
from orcheval.unified_evaluator import UnifiedEvaluator  # type: ignore  # noqa: E402


SUPPORTED_TARGETS = {
    "airflow": Orchestrator.AIRFLOW,
    "prefect": Orchestrator.PREFECT,
    "dagster": Orchestrator.DAGSTER,
}
EVALUABLE_GENERATION_STATUSES = {
    "generated",
    "artifact_emitted_with_error",
    "artifact_emitted_with_timeout",
}


def load_generation_records(run_id: str) -> list[dict[str, str]]:
    records: list[dict[str, str]] = []
    records_root = RESULTS_ROOT / run_id / "records"
    for kind in ("direct", "mediated"):
        kind_dir = records_root / kind
        if not kind_dir.exists():
            continue
        for path in sorted(kind_dir.glob("*.json")):
            payload = read_json_if_exists(path)
            if isinstance(payload, dict):
                records.append({str(key): payload.get(key, "") for key in payload.keys()})
    return records


def select_records(
    rows: list[dict[str, str]],
    *,
    route_family: str | None,
    target: str | None,
    method_id: str | None,
    model_id: str | None,
    experiment_ids: set[str],
    limit: int | None,
) -> list[dict[str, str]]:
    chosen: list[dict[str, str]] = []
    for row in rows:
        if route_family and str(row.get("route_family")) != route_family:
            continue
        if target and str(row.get("target")) != target:
            continue
        if method_id and str(row.get("method_id")) != method_id:
            continue
        if model_id and str(row.get("model_id")) != model_id:
            continue
        if experiment_ids and str(row.get("experiment_id")) not in experiment_ids:
            continue
        chosen.append(row)
        if limit is not None and len(chosen) >= limit:
            break
    return chosen


def evaluation_dir(run_id: str, row: dict[str, str]) -> Path:
    return (
        RESULTS_ROOT
        / run_id
        / "evaluations"
        / str(row["route_family"])
        / str(row["phase"])
        / str(row["target"])
        / str(row["method_id"])
        / slugify(str(row["model_id"]))
        / slugify(str(row["pipeline_id"]))
        / f"replicate_{row['replicate']}"
        / str(row["experiment_id"])
    )


def status_path(run_id: str, experiment_id: str) -> Path:
    return RESULTS_ROOT / run_id / "records" / "evaluation" / f"{experiment_id}.json"


def build_evaluator(target_version: str) -> UnifiedEvaluator:
    return UnifiedEvaluator(
        alpha=0.5,
        artifacts_dir=None,
        include_generation_context=True,
        orchestrator_version=target_version,
        track_carbon=False,
        enable_energy_evaluation=False,
    )


def run_evaluation(run_id: str, row: dict[str, str]) -> dict[str, Any]:
    experiment_id = str(row["experiment_id"])
    target = str(row["target"])
    started_at = utc_now_iso()
    started = time.time()
    out_dir = ensure_dir(evaluation_dir(run_id, row))
    record_file = status_path(run_id, experiment_id)
    artifact_file = Path(str(row.get("artifact_file", "")))

    if str(row.get("status")) not in EVALUABLE_GENERATION_STATUSES or not artifact_file.exists():
        record = {
            "experiment_id": experiment_id,
            "run_id": run_id,
            "target": target,
            "method_id": row["method_id"],
            "route_family": row["route_family"],
            "model_id": row["model_id"],
            "pipeline_id": row["pipeline_id"],
            "replicate": row["replicate"],
            "status": "skipped_generation_failed",
            "started_at": started_at,
            "finished_at": utc_now_iso(),
            "duration_s": 0.0,
            "artifact_file": str(artifact_file),
            "evaluation_file": "",
            "passed_executable": False,
        }
        write_json(record_file, record)
        return record

    if target not in SUPPORTED_TARGETS:
        record = {
            "experiment_id": experiment_id,
            "run_id": run_id,
            "target": target,
            "method_id": row["method_id"],
            "route_family": row["route_family"],
            "model_id": row["model_id"],
            "pipeline_id": row["pipeline_id"],
            "replicate": row["replicate"],
            "status": "skipped_unsupported_target",
            "started_at": started_at,
            "finished_at": utc_now_iso(),
            "duration_s": 0.0,
            "artifact_file": str(artifact_file),
            "evaluation_file": "",
            "passed_executable": False,
        }
        write_json(record_file, record)
        return record

    evaluator = build_evaluator(str(row["target_version"]))
    try:
        payload = evaluator.evaluate(artifact_file, orchestrator=SUPPORTED_TARGETS[target])
        status = "evaluated"
        error_message = ""
    except Exception as exc:  # noqa: BLE001
        payload = {"error": f"{type(exc).__name__}: {exc}"}
        status = "evaluation_failed"
        error_message = str(exc)

    evaluation_file = out_dir / "unified_evaluation.json"
    write_json(evaluation_file, payload)

    summary = payload.get("summary", {}) if isinstance(payload, dict) else {}
    record = {
        "experiment_id": experiment_id,
        "run_id": run_id,
        "phase": row["phase"],
        "target": target,
        "target_version": row["target_version"],
        "method_id": row["method_id"],
        "route_family": row["route_family"],
        "model_id": row["model_id"],
        "pipeline_id": row["pipeline_id"],
        "replicate": row["replicate"],
        "status": status,
        "started_at": started_at,
        "finished_at": utc_now_iso(),
        "duration_s": round(time.time() - started, 4),
        "artifact_file": str(artifact_file),
        "evaluation_file": str(evaluation_file),
        "passed_executable": bool(summary.get("passed_executable", False)),
        "combined_score": summary.get("combined_score"),
        "static_score": summary.get("static_score"),
        "compliance_score": summary.get("compliance_score"),
        "energy_mode_used": summary.get("energy_mode_used"),
        "error_message": error_message,
    }
    write_json(record_file, record)
    return record


def main() -> None:
    parser = argparse.ArgumentParser(description="Evaluate Chapter 10 generated artifacts with orcheval.")
    parser.add_argument("--run-id", required=True)
    parser.add_argument("--route-family", choices=["direct", "mediated"])
    parser.add_argument("--target")
    parser.add_argument("--method-id")
    parser.add_argument("--model-id")
    parser.add_argument("--experiment-id", action="append", default=[])
    parser.add_argument("--limit", type=int)
    parser.add_argument("--force", action="store_true")
    args = parser.parse_args()

    load_env_file()
    rows = load_generation_records(args.run_id)
    selected = select_records(
        rows,
        route_family=args.route_family,
        target=args.target,
        method_id=args.method_id,
        model_id=args.model_id,
        experiment_ids=set(args.experiment_id),
        limit=args.limit,
    )

    records: list[dict[str, Any]] = []
    for row in selected:
        record_file = status_path(args.run_id, str(row["experiment_id"]))
        if record_file.exists() and not args.force:
            existing = read_json_if_exists(record_file)
            if isinstance(existing, dict):
                existing_status = str(existing.get("status"))
                current_generation_status = str(row.get("status", ""))
                artifact_file = Path(str(row.get("artifact_file", "")))
                generation_now_evaluable = (
                    current_generation_status in EVALUABLE_GENERATION_STATUSES and artifact_file.exists()
                )
                if existing_status == "evaluated":
                    records.append(existing)
                    continue
                if existing_status == "skipped_unsupported_target":
                    records.append(existing)
                    continue
                if existing_status == "skipped_generation_failed" and not generation_now_evaluable:
                    records.append(existing)
                    continue
        records.append(run_evaluation(args.run_id, row))

    out_csv = RESULTS_ROOT / args.run_id / "evaluation_records.csv"
    summary_json = RESULTS_ROOT / args.run_id / "evaluation_summary.json"
    fieldnames = [
        "experiment_id",
        "run_id",
        "phase",
        "target",
        "target_version",
        "method_id",
        "route_family",
        "model_id",
        "pipeline_id",
        "replicate",
        "status",
        "started_at",
        "finished_at",
        "duration_s",
        "artifact_file",
        "evaluation_file",
        "passed_executable",
        "combined_score",
        "static_score",
        "compliance_score",
        "energy_mode_used",
        "error_message",
    ]
    csv_rows = [{key: record.get(key, "") for key in fieldnames} for record in records]
    write_csv_rows(out_csv, csv_rows, fieldnames)
    write_json(
        summary_json,
        {
            "run_id": args.run_id,
            "rows_considered": len(selected),
            "evaluated": sum(1 for item in records if item["status"] == "evaluated"),
            "passed_executable": sum(1 for item in records if item.get("passed_executable")),
            "skipped_generation_failed": sum(1 for item in records if item["status"] == "skipped_generation_failed"),
            "skipped_unsupported_target": sum(1 for item in records if item["status"] == "skipped_unsupported_target"),
            "evaluation_failed": sum(1 for item in records if item["status"] == "evaluation_failed"),
            "records_file": str(out_csv),
        },
    )

    print(f"Processed {len(selected)} evaluation rows")
    print(f"Wrote records to {out_csv}")
    print(f"Wrote summary to {summary_json}")


if __name__ == "__main__":
    main()
