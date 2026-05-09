#!/usr/bin/env python3
from __future__ import annotations

import argparse
import json
import os
import subprocess
import sys
import tempfile
import time
from pathlib import Path
from typing import Any

from _common import (
    MANIFESTS_ROOT,
    RESULTS_ROOT,
    SPECMATTERS_ROOT,
    coerce_text,
    ensure_dir,
    env_float,
    env_int,
    load_env_file,
    read_csv_rows,
    read_json,
    resolve_matrix_file,
    safe_json_loads,
    slugify,
    utc_now_iso,
    write_csv_rows,
    write_json,
    write_text,
)


ORCHESTRATORS = {"airflow", "prefect", "dagster"}


def load_method_map() -> dict[str, dict[str, Any]]:
    methods_path = MANIFESTS_ROOT.parent / "configs" / "methods.json"
    data = read_json(methods_path)
    return {item["id"]: item for item in data["methods"]}


def select_rows(
    rows: list[dict[str, str]],
    *,
    experiment_ids: set[str],
    target: str | None,
    method_id: str | None,
    model_id: str | None,
    limit: int | None,
) -> list[dict[str, str]]:
    chosen: list[dict[str, str]] = []
    for row in rows:
        if str(row.get("route_family")) != "direct":
            continue
        if str(row.get("target")) not in ORCHESTRATORS:
            continue
        if str(row.get("enabled", "")).lower() not in {"true", "1", "yes"}:
            continue
        if experiment_ids and str(row.get("experiment_id")) not in experiment_ids:
            continue
        if target and str(row.get("target")) != target:
            continue
        if method_id and str(row.get("method_id")) != method_id:
            continue
        if model_id and str(row.get("model_id")) != model_id:
            continue
        chosen.append(row)
        if limit is not None and len(chosen) >= limit:
            break
    return chosen


def build_config(model_id: str) -> dict[str, Any]:
    token = os.environ.get("DEEPINFRA_TOKEN", "").strip()
    if not token:
        raise SystemExit("DEEPINFRA_TOKEN is required in the Chapter 10 .env before direct generation can run.")
    base_url = os.environ.get("DEEPINFRA_BASE_URL", "https://api.deepinfra.com/v1/openai").strip()
    max_tokens = env_int("CH10_DEFAULT_MAX_TOKENS", 20000)
    temperature = env_float("CH10_DEFAULT_TEMPERATURE", 0.0)

    return {
        "model_settings": {
            "active_provider": "deepinfra",
            "deepinfra": {
                "active_model": "selected",
                "models": {
                    "selected": {
                        "model_name": model_id,
                        "api_key": token,
                        "base_url": base_url,
                        "max_tokens": max_tokens,
                        "temperature": temperature,
                    }
                },
            },
        }
    }


def row_output_dir(run_id: str, row: dict[str, str]) -> Path:
    return (
        RESULTS_ROOT
        / run_id
        / "generated"
        / "direct"
        / str(row["phase"])
        / str(row["target"])
        / str(row["method_id"])
        / slugify(str(row["model_id"]))
        / slugify(str(row["pipeline_id"]))
        / f"replicate_{row['replicate']}"
        / str(row["experiment_id"])
    )


def status_paths(run_id: str, experiment_id: str) -> tuple[Path, Path]:
    record_dir = RESULTS_ROOT / run_id / "records" / "direct"
    return record_dir / f"{experiment_id}.json", record_dir


def run_generation(row: dict[str, str], method_map: dict[str, dict[str, Any]]) -> dict[str, Any]:
    experiment_id = str(row["experiment_id"])
    run_id = str(row["run_id"])
    output_dir = ensure_dir(row_output_dir(run_id, row))
    stdout_path = output_dir / "generator.stdout.json"
    stderr_path = output_dir / "generator.stderr.log"
    config_path = output_dir / "llm_config.json"
    artifact_path = output_dir / "artifact.py"
    record_path, _ = status_paths(run_id, experiment_id)

    method = method_map[str(row["method_id"])]
    script_path = Path(str(method["script_path"]))
    if not script_path.exists():
        raise FileNotFoundError(f"Direct-generation script not found: {script_path}")

    config = build_config(str(row["model_id"]))
    write_json(config_path, config)

    cmd = [
        sys.executable,
        str(script_path),
        "--config",
        str(config_path),
        "--input",
        str(row["input_file"]),
        "--orchestrator",
        str(row["target"]),
        "--model",
        "selected",
        "--output-dir",
        str(output_dir),
        "--output-filename",
        artifact_path.name,
        "--skip-dependency-check",
    ]

    started_at = utc_now_iso()
    started = time.time()
    timeout_seconds = env_int("CH10_DEFAULT_GENERATION_TIMEOUT_SECONDS", 900)
    timed_out = False
    try:
        proc = subprocess.run(
            cmd,
            cwd=str(SPECMATTERS_ROOT),
            capture_output=True,
            text=True,
            check=False,
            timeout=timeout_seconds,
        )
    except subprocess.TimeoutExpired as exc:
        timed_out = True
        proc = subprocess.CompletedProcess(
            args=cmd,
            returncode=124,
            stdout=coerce_text(exc.stdout),
            stderr=coerce_text(exc.stderr) + f"\nGeneration timed out after {timeout_seconds}s.\n",
        )
    finished_at = utc_now_iso()
    duration_s = round(time.time() - started, 4)

    write_text(stdout_path, proc.stdout)
    write_text(stderr_path, proc.stderr)

    payload = safe_json_loads(proc.stdout.strip()) or {}
    metadata_file = str(payload.get("metadata_file", output_dir / "generation_metadata.json"))
    code_file = str(payload.get("code_file", artifact_path))
    has_artifact = Path(code_file).exists()
    if timed_out:
        status = "artifact_emitted_with_timeout" if has_artifact else "generation_timed_out"
    elif proc.returncode == 0 and has_artifact:
        status = "generated"
    elif has_artifact:
        status = "artifact_emitted_with_error"
    else:
        status = "generation_failed"

    record = {
        "experiment_id": experiment_id,
        "phase": row["phase"],
        "run_id": run_id,
        "pipeline_id": row["pipeline_id"],
        "target": row["target"],
        "target_version": row["target_version"],
        "method_id": row["method_id"],
        "route_family": row["route_family"],
        "model_id": row["model_id"],
        "replicate": row["replicate"],
        "status": status,
        "started_at": started_at,
        "finished_at": finished_at,
        "duration_s": duration_s,
        "generator_exit_code": proc.returncode,
        "timed_out": timed_out,
        "output_dir": str(output_dir),
        "artifact_file": code_file,
        "metadata_file": metadata_file,
        "stdout_file": str(stdout_path),
        "stderr_file": str(stderr_path),
        "input_file": row["input_file"],
        "generator_payload": payload,
    }
    write_json(record_path, record)
    return record


def main() -> None:
    parser = argparse.ArgumentParser(description="Run direct Chapter 10 code generation rows.")
    parser.add_argument("--phase", choices=["screening", "core"], required=True)
    parser.add_argument("--run-id", required=True)
    parser.add_argument("--matrix-file", help="Optional explicit matrix file path")
    parser.add_argument("--limit", type=int)
    parser.add_argument("--target")
    parser.add_argument("--method-id")
    parser.add_argument("--model-id")
    parser.add_argument("--experiment-id", action="append", default=[])
    parser.add_argument("--force", action="store_true")
    parser.add_argument("--retry-non-generated", action="store_true")
    args = parser.parse_args()

    load_env_file()
    matrix_file = Path(args.matrix_file) if args.matrix_file else resolve_matrix_file(args.phase, args.run_id)
    rows = read_csv_rows(matrix_file)
    method_map = load_method_map()
    selected = select_rows(
        rows,
        experiment_ids=set(args.experiment_id),
        target=args.target,
        method_id=args.method_id,
        model_id=args.model_id,
        limit=args.limit,
    )

    records: list[dict[str, Any]] = []
    for row in selected:
        record_path, _ = status_paths(args.run_id, str(row["experiment_id"]))
        if record_path.exists() and not args.force:
            existing = read_json(record_path)
            existing_status = str(existing.get("status", ""))
            if existing_status == "generated" and Path(str(existing.get("artifact_file", ""))).exists():
                records.append(existing)
                continue
            if existing_status and not args.retry_non_generated:
                records.append(existing)
                continue
        records.append(run_generation(row, method_map))

    out_csv = RESULTS_ROOT / args.run_id / "direct_generation_records.csv"
    summary_json = RESULTS_ROOT / args.run_id / "direct_generation_summary.json"
    fieldnames = [
        "experiment_id",
        "phase",
        "run_id",
        "pipeline_id",
        "target",
        "target_version",
        "method_id",
        "route_family",
        "model_id",
        "replicate",
        "status",
        "started_at",
        "finished_at",
        "duration_s",
        "generator_exit_code",
        "timed_out",
        "output_dir",
        "artifact_file",
        "metadata_file",
        "stdout_file",
        "stderr_file",
        "input_file",
    ]
    csv_rows = [{key: record.get(key, "") for key in fieldnames} for record in records]
    write_csv_rows(out_csv, csv_rows, fieldnames)
    write_json(
        summary_json,
        {
            "run_id": args.run_id,
            "phase": args.phase,
            "rows_considered": len(selected),
            "generated": sum(1 for item in records if item["status"] == "generated"),
            "failed": sum(1 for item in records if item["status"] != "generated"),
            "records_file": str(out_csv),
        },
    )

    print(f"Processed {len(selected)} direct-generation rows")
    print(f"Wrote records to {out_csv}")
    print(f"Wrote summary to {summary_json}")


if __name__ == "__main__":
    main()
