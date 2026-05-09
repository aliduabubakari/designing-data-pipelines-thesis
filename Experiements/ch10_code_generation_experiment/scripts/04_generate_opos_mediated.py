#!/usr/bin/env python3
from __future__ import annotations

import argparse
import json
import os
import subprocess
import sys
import time
from pathlib import Path
from typing import Any

from _common import (
    PIPELINE_CODEGEN_ROOT,
    RESULTS_ROOT,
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


def normalize_deepinfra_base_url(raw: str) -> str:
    value = str(raw or "").strip().rstrip("/")
    if not value:
        return "https://api.deepinfra.com/v1/openai/chat/completions"
    if value.endswith("/chat/completions"):
        return value
    if value.endswith("/v1/openai"):
        return value + "/chat/completions"
    return value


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
        if str(row.get("route_family")) != "mediated":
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


def row_output_dir(run_id: str, row: dict[str, str]) -> Path:
    return (
        RESULTS_ROOT
        / run_id
        / "generated"
        / "mediated"
        / str(row["phase"])
        / str(row["target"])
        / str(row["method_id"])
        / slugify(str(row["model_id"]))
        / slugify(str(row["pipeline_id"]))
        / f"replicate_{row['replicate']}"
        / str(row["experiment_id"])
    )


def status_paths(run_id: str, experiment_id: str) -> tuple[Path, Path]:
    record_dir = RESULTS_ROOT / run_id / "records" / "mediated"
    return record_dir / f"{experiment_id}.json", record_dir


def create_generation_metadata(row: dict[str, str], output_dir: Path, artifact_file: Path) -> Path:
    metadata_path = output_dir / "generation_metadata.json"
    if metadata_path.exists():
        return metadata_path
    payload = {
        "run_type": str(row["method_id"]),
        "timestamp": utc_now_iso(),
        "input_file": str(row["input_file"]),
        "pipeline_id": str(row["pipeline_id"]),
        "orchestrator": str(row["target"]),
        "target_version": str(row["target_version"]),
        "model_info": {
            "provider": "deepinfra",
            "model_name": str(row["model_id"]),
            "model_key": str(row["model_id"]),
        },
        "resolved_output_dir": str(output_dir),
        "resolved_output_filename": artifact_file.name,
        "code_file": str(artifact_file),
        "strategy": str(row["method_id"]),
    }
    write_json(metadata_path, payload)
    return metadata_path


def run_generation(row: dict[str, str]) -> dict[str, Any]:
    experiment_id = str(row["experiment_id"])
    run_id = str(row["run_id"])
    output_dir = ensure_dir(row_output_dir(run_id, row))
    stdout_path = output_dir / "generator.stdout.json"
    stderr_path = output_dir / "generator.stderr.log"
    record_path, _ = status_paths(run_id, experiment_id)

    target = str(row["target"])
    mode = "template" if str(row["method_id"]) == "opos_template" else "llm-assisted"
    cmd = [
        sys.executable,
        str(PIPELINE_CODEGEN_ROOT / "src" / "pipeline_codegen" / "cli" / "generate.py"),
        "--input",
        str(row["input_file"]),
        "--target",
        target,
        "--target-version",
        str(row["target_version"]),
        "--out-dir",
        str(output_dir),
        "--mode",
        mode,
        "--json-report",
        "--strict",
        "--no-kb-remote",
    ]

    if mode == "llm-assisted":
        token = os.environ.get("DEEPINFRA_TOKEN", "").strip()
        if not token:
            raise SystemExit("DEEPINFRA_TOKEN is required in the Chapter 10 .env before mediated generation can run.")
        cmd.extend(
            [
                "--llm-provider",
                "deepinfra",
                "--llm-model",
                str(row["model_id"]),
                "--llm-api-key",
                token,
                "--llm-base-url",
                normalize_deepinfra_base_url(
                    os.environ.get("DEEPINFRA_BASE_URL", "https://api.deepinfra.com/v1/openai")
                ),
                "--llm-timeout-seconds",
                str(env_int("CH10_DEFAULT_LLM_TIMEOUT_SECONDS", 300)),
                "--llm-temperature",
                str(env_float("CH10_DEFAULT_TEMPERATURE", 0.0)),
                "--llm-max-tokens",
                str(env_int("CH10_DEFAULT_MAX_TOKENS", 20000)),
                "--llm-env-file",
                str((PIPELINE_CODEGEN_ROOT / ".env").resolve()) if (PIPELINE_CODEGEN_ROOT / ".env").exists() else str((RESULTS_ROOT.parent / ".env").resolve()),
            ]
        )

    env = os.environ.copy()
    env["PYTHONPATH"] = str(PIPELINE_CODEGEN_ROOT / "src") + (os.pathsep + env["PYTHONPATH"] if env.get("PYTHONPATH") else "")

    started_at = utc_now_iso()
    started = time.time()
    timeout_seconds = env_int("CH10_DEFAULT_GENERATION_TIMEOUT_SECONDS", 900)
    timed_out = False
    try:
        proc = subprocess.run(
            cmd,
            cwd=str(PIPELINE_CODEGEN_ROOT),
            capture_output=True,
            text=True,
            check=False,
            env=env,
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
    manifest_path = output_dir / "artifacts.json"
    artifacts = read_json(manifest_path) if manifest_path.exists() else {}
    entrypoint = str(artifacts.get("entrypoint", ""))
    artifact_file = output_dir / entrypoint if entrypoint else Path()
    metadata_path = create_generation_metadata(row, output_dir, artifact_file) if artifact_file else output_dir / "generation_metadata.json"
    has_artifact = manifest_path.exists() and bool(entrypoint) and artifact_file.exists()

    if timed_out:
        status = "artifact_emitted_with_timeout" if has_artifact else "generation_timed_out"
    elif proc.returncode in {0, 2} and has_artifact:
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
        "target": target,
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
        "artifact_file": str(artifact_file) if artifact_file else "",
        "metadata_file": str(metadata_path),
        "manifest_file": str(manifest_path),
        "stdout_file": str(stdout_path),
        "stderr_file": str(stderr_path),
        "input_file": row["input_file"],
        "generator_payload": payload,
    }
    write_json(record_path, record)
    return record


def main() -> None:
    parser = argparse.ArgumentParser(description="Run OPOS-mediated Chapter 10 generation rows.")
    parser.add_argument("--phase", choices=["screening", "core", "portability_extension"], required=True)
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
        records.append(run_generation(row))

    out_csv = RESULTS_ROOT / args.run_id / "mediated_generation_records.csv"
    summary_json = RESULTS_ROOT / args.run_id / "mediated_generation_summary.json"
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
        "manifest_file",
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

    print(f"Processed {len(selected)} mediated-generation rows")
    print(f"Wrote records to {out_csv}")
    print(f"Wrote summary to {summary_json}")


if __name__ == "__main__":
    main()
