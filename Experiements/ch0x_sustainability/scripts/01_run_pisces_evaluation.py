#!/usr/bin/env python3
"""
01_run_pisces_evaluation.py — Run PISCES sustainability assessment on all
generated artifacts from the Ch10 code generation experiment.

Reads generation records from ch10_code_generation_experiment/results/screening01/
and runs PISCES unified evaluation on each generated artifact.

Usage:
    python scripts/01_run_pisces_evaluation.py [--limit N] [--route-family direct|mediated]
                                               [--target airflow|prefect|dagster]
                                               [--force] [--dry-run]
"""
from __future__ import annotations

import argparse
import subprocess
import sys
import time
import traceback
from pathlib import Path
from typing import Any

# Make _common importable
sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "scripts"))

from _common import (
    PISCES_ROOT,
    find_generated_artifacts,
    load_env_file,
    load_pisces_record,
    pisces_report_path,
    read_json_if_exists,
    utc_now_iso,
    write_json,
    write_pisces_record,
)


# ── Configuration defaults ───────────────────────────────────────────────────
# These can be overridden via environment variables:
#   PISCES_ENERGY_MODE, PISCES_MAX_ROWS, PISCES_MAX_TASKS, PISCES_TIMEOUT_S,
#   PISCES_CARBON_COUNTRY, PISCES_CARBON_SCALE_FACTOR, PISCES_SEED

DEFAULT_ENERGY_MODE = "fuzz_fill"       # deterministic, no LLM needed
DEFAULT_MAX_ROWS = 100
DEFAULT_MAX_TASKS = 25
DEFAULT_TIMEOUT_S = 120
DEFAULT_CARBON_COUNTRY = "ITA"
DEFAULT_CARBON_SCALE_FACTOR = 50.0
DEFAULT_SEED = 1729


def _env(name: str, default: str) -> str:
    import os
    return os.environ.get(name, default)


def run_pisces_on_artifact(artifact: dict[str, Any]) -> dict[str, Any]:
    """
    Run PISCES on a single generated artifact via subprocess.

    Uses the pisces-unified CLI so it runs in its own process with proper
    PYTHONPATH and CodeCarbon isolation.
    """
    import os

    experiment_id = artifact["experiment_id"]
    artifact_path = Path(artifact["artifact_file"])
    route_family = artifact["route_family"]
    target = artifact["target"]

    report_path = pisces_report_path(route_family, experiment_id)
    report_path.parent.mkdir(parents=True, exist_ok=True)

    energy_mode = _env("PISCES_ENERGY_MODE", DEFAULT_ENERGY_MODE)
    max_rows = _env("PISCES_MAX_ROWS", str(DEFAULT_MAX_ROWS))
    max_tasks = _env("PISCES_MAX_TASKS", str(DEFAULT_MAX_TASKS))
    timeout_s = _env("PISCES_TIMEOUT_S", str(DEFAULT_TIMEOUT_S))
    carbon_country = _env("PISCES_CARBON_COUNTRY", DEFAULT_CARBON_COUNTRY)
    carbon_scale = _env("PISCES_CARBON_SCALE_FACTOR", str(DEFAULT_CARBON_SCALE_FACTOR))
    seed = _env("PISCES_SEED", str(DEFAULT_SEED))

    # Build the command
    cmd = [
        sys.executable, "-m", "pisces.unified_evaluator",
        str(artifact_path),
        "--orchestrator", target,
        "--enable-energy-eval",
        "--energy-mode", energy_mode,
        "--energy-max-rows", max_rows,
        "--energy-max-tasks", max_tasks,
        "--energy-timeout-s", timeout_s,
        "--energy-seed", seed,
        "--energy-execution-adapter", "representative",
        "--track-carbon",
        "--carbon-country-iso", carbon_country,
        "--carbon-scale-factor", carbon_scale,
        "--out-dir", str(report_path.parent),
        "--knowledge-pack-mode", "legacy",
    ]

    started_at = utc_now_iso()
    started = time.time()

    try:
        proc = subprocess.run(
            cmd,
            cwd=str(PISCES_ROOT),
            capture_output=True,
            text=True,
            check=False,
            timeout=int(timeout_s) + 60,  # give extra for subprocess overhead
            env={**os.environ, "PYTHONPATH": f"{PISCES_ROOT / 'src'}{os.pathsep}{os.environ.get('PYTHONPATH', '')}"},
        )
    except subprocess.TimeoutExpired as exc:
        duration_s = round(time.time() - started, 4)
        return {
            "experiment_id": experiment_id,
            "status": "pisces_timeout",
            "started_at": started_at,
            "finished_at": utc_now_iso(),
            "duration_s": duration_s,
            "exit_code": 124,
            "stdout_tail": (exc.stdout or b"").decode("utf-8", errors="replace")[-2000:] if exc.stdout else "",
            "stderr_tail": (exc.stderr or b"").decode("utf-8", errors="replace")[-2000:] if exc.stderr else "",
            "error": f"Timeout after {timeout_s}s",
        }
    except Exception as exc:
        duration_s = round(time.time() - started, 4)
        return {
            "experiment_id": experiment_id,
            "status": "pisces_error",
            "started_at": started_at,
            "finished_at": utc_now_iso(),
            "duration_s": duration_s,
            "exit_code": -1,
            "stdout_tail": "",
            "stderr_tail": "",
            "error": f"{type(exc).__name__}: {exc}",
        }

    duration_s = round(time.time() - started, 4)
    finished_at = utc_now_iso()

    # Find the generated report file
    generated_reports = sorted(report_path.parent.glob("pisces_*.json"), key=lambda p: p.stat().st_mtime, reverse=True)
    actual_report_path = generated_reports[0] if generated_reports else None

    # Rename to our canonical name
    if actual_report_path and actual_report_path != report_path:
        try:
            actual_report_path.rename(report_path)
        except OSError:
            report_path = actual_report_path  # use whatever we have

    # Determine status from report content
    status = "pisces_evaluated" if proc.returncode == 0 else "pisces_completed_with_errors"
    pisces_report = read_json_if_exists(report_path)

    result = {
        "experiment_id": experiment_id,
        "route_family": route_family,
        "target": target,
        "method_id": artifact["method_id"],
        "model_id": artifact["model_id"],
        "pipeline_id": artifact["pipeline_id"],
        "replicate": artifact["replicate"],
        "status": status,
        "started_at": started_at,
        "finished_at": finished_at,
        "duration_s": duration_s,
        "exit_code": proc.returncode,
        "artifact_file": str(artifact_path),
        "pisces_report_file": str(report_path),
        "stdout_tail": proc.stdout[-2000:] if proc.stdout else "",
        "stderr_tail": proc.stderr[-2000:] if proc.stderr else "",
        "error": "",
    }

    # Quick summary from report if available
    if pisces_report and isinstance(pisces_report, dict):
        energy = pisces_report.get("energy", {})
        heuristic = energy.get("heuristic", {}) if isinstance(energy, dict) else {}
        measurements = energy.get("measurements", {}) if isinstance(energy, dict) else {}

        # Rules: {"rule_count": N, "rules": ["RULE_ID", ...]}
        rules_wrapper = heuristic.get("rules", {}) if isinstance(heuristic, dict) else {}
        if isinstance(rules_wrapper, dict):
            eco_rule_ids = rules_wrapper.get("rules", []) if isinstance(rules_wrapper.get("rules"), list) else []
            result["eco_rules_fired"] = rules_wrapper.get("rule_count", len(eco_rule_ids))
            # Heuristic rules are just string IDs; severity info not in this field
            result["eco_rules_major"] = 0
            result["eco_rules_minor"] = 0
        else:
            result["eco_rules_fired"] = 0
            result["eco_rules_major"] = 0
            result["eco_rules_minor"] = 0

        # Runtime energy
        runtime = measurements.get("runtime", {}) if isinstance(measurements, dict) else {}
        ep = runtime.get("energy_profile", {}) if isinstance(runtime, dict) else {}
        result["runtime_energy_kwh"] = ep.get("energy_consumed_kwh")
        result["runtime_emissions_kgco2eq"] = ep.get("emissions_kgco2eq")
        result["runtime_duration_s"] = runtime.get("duration_s")

        # Import/build energy
        ib = measurements.get("import_build", {}) if isinstance(measurements, dict) else {}
        ib_ep = ib.get("energy_profile", {}) if isinstance(ib, dict) else {}
        result["import_energy_kwh"] = ib_ep.get("energy_consumed_kwh")
        result["import_emissions_kgco2eq"] = ib_ep.get("emissions_kgco2eq")
        result["import_duration_s"] = ib.get("duration_s")

        # Structural metrics
        metrics = heuristic.get("metrics", {}) if isinstance(heuristic, dict) else {}
        if isinstance(metrics, dict):
            result["total_tasks"] = metrics.get("total_tasks")
            result["total_edges"] = metrics.get("total_edges")
            result["parallelism_index"] = metrics.get("parallelism_index")
            result["max_fan_out"] = metrics.get("max_fan_out")
            result["critical_path_length"] = metrics.get("critical_path_length")

    return result


def main() -> None:
    parser = argparse.ArgumentParser(
        description="Run PISCES sustainability evaluation on Ch10 generated artifacts."
    )
    parser.add_argument("--limit", type=int, help="Limit number of artifacts to evaluate")
    parser.add_argument("--route-family", choices=["direct", "mediated"],
                        help="Only evaluate one route family")
    parser.add_argument("--target", choices=["airflow", "prefect", "dagster"],
                        help="Only evaluate one target orchestrator")
    parser.add_argument("--model-id", help="Only evaluate a specific model")
    parser.add_argument("--pipeline-id", help="Only evaluate a specific pipeline")
    parser.add_argument("--experiment-id", help="Only evaluate a specific experiment ID")
    parser.add_argument("--force", action="store_true",
                        help="Re-run even if PISCES record already exists")
    parser.add_argument("--dry-run", action="store_true",
                        help="Print what would be evaluated without running")
    parser.add_argument("--retry-failed", action="store_true",
                        help="Retry artifacts whose previous PISCES run failed")
    args = parser.parse_args()

    load_env_file()

    # Discover artifacts
    artifacts = find_generated_artifacts(status_filter={"generated"})
    print(f"Found {len(artifacts)} generated artifacts with status='generated'")

    # Apply filters
    selected = []
    for a in artifacts:
        if args.route_family and a["route_family"] != args.route_family:
            continue
        if args.target and a["target"] != args.target:
            continue
        if args.model_id and a["model_id"] != args.model_id:
            continue
        if args.pipeline_id and a["pipeline_id"] != args.pipeline_id:
            continue
        if args.experiment_id and a["experiment_id"] != args.experiment_id:
            continue

        # Check if already evaluated
        existing = load_pisces_record(a["experiment_id"])
        if existing and not args.force:
            existing_status = str(existing.get("status", ""))
            if existing_status == "pisces_evaluated":
                continue  # skip successfully evaluated
            if existing_status and not args.retry_failed:
                continue  # skip non-success without retry flag

        selected.append(a)
        if args.limit and len(selected) >= args.limit:
            break

    print(f"Selected {len(selected)} artifacts for PISCES evaluation")

    if args.dry_run:
        for a in selected:
            print(f"  [{a['route_family']}] {a['experiment_id']}: "
                  f"{a['target']}/{a['model_id']}/{a['pipeline_id']} → {a['artifact_file']}")
        return

    # Run evaluations
    records: list[dict[str, Any]] = []
    for i, artifact in enumerate(selected):
        eid = artifact["experiment_id"]
        print(f"[{i+1}/{len(selected)}] Evaluating {eid} "
              f"({artifact['route_family']}, {artifact['target']}, {artifact['model_id']}) ...",
              end=" ", flush=True)

        try:
            record = run_pisces_on_artifact(artifact)
            records.append(record)
            write_pisces_record(eid, record)
            status = record["status"]
            eco = record.get("eco_rules_fired", "?")
            print(f"{status} (eco rules: {eco})")
        except Exception as exc:
            print(f"UNEXPECTED ERROR: {exc}")
            traceback.print_exc()
            error_record = {
                "experiment_id": eid,
                "status": "script_error",
                "error": f"{type(exc).__name__}: {exc}",
                "traceback": traceback.format_exc(),
            }
            records.append(error_record)
            write_pisces_record(eid, error_record)

    # Write summary
    from _common import write_csv_rows, RESULTS_ROOT as R

    summary_fields = [
        "experiment_id", "route_family", "target", "method_id", "model_id",
        "pipeline_id", "replicate", "status", "started_at", "finished_at",
        "duration_s", "exit_code", "artifact_file", "pisces_report_file",
        "eco_rules_fired", "eco_rules_major", "eco_rules_minor",
        "runtime_energy_kwh", "runtime_emissions_kgco2eq", "runtime_duration_s",
        "import_energy_kwh", "import_emissions_kgco2eq", "import_duration_s",
        "total_tasks", "total_edges", "parallelism_index", "max_fan_out",
        "error",
    ]
    csv_path = R / "pisces_evaluation_records.csv"
    write_csv_rows(csv_path, records, summary_fields)

    succeeded = sum(1 for r in records if r["status"] == "pisces_evaluated")
    failed = sum(1 for r in records if r["status"] != "pisces_evaluated")
    print(f"\nDone. {succeeded} succeeded, {failed} failed/error/timeout.")
    print(f"Records written to {csv_path}")


if __name__ == "__main__":
    main()
