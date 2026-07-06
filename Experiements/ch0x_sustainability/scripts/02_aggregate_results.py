#!/usr/bin/env python3
"""
02_aggregate_results.py — Flatten PISCES JSON reports into a structured CSV
for statistical analysis.

Walks all PISCES reports in results/screening01/pisces_reports/{direct,mediated}/
and extracts key metrics into a flat table.

Usage:
    python scripts/02_aggregate_results.py [--out results/screening01/pisces_metrics_flat.csv]
"""
from __future__ import annotations

import argparse
import sys
from pathlib import Path
from typing import Any

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "scripts"))

from _common import (
    PISCES_REPORTS_DIR,
    RESULTS_ROOT,
    read_json_if_exists,
    write_csv_rows,
)


RULE_IDS = [
    "SENSOR_POKE_MODE",
    "DEEP_SEQUENTIAL_CHAIN",
    "HIGH_XCOM_INTENSITY",
    "HIGH_FREQUENCY_HEAVY_COMPUTE",
    "LARGE_FAN_OUT",
    "NO_DEPENDENCIES_DETECTED",
    "SPEC_CODE_EDGE_MISMATCH",
]


def normalize_fired_rules(rules_payload: Any) -> list[dict[str, Any]]:
    """
    Normalize PISCES fired-rule payloads across schema variants.

    Older drafts represented rules as plain string IDs. Current PISCES reports
    store full rule dictionaries with rule_id, severity, evidence, and
    recommendation. The downstream analysis needs the actual IDs and severities,
    not stringified dictionaries.
    """
    if not isinstance(rules_payload, list):
        return []

    normalized: list[dict[str, Any]] = []
    for item in rules_payload:
        if isinstance(item, dict):
            rule_id = str(item.get("rule_id", "")).strip()
            if not rule_id:
                continue
            normalized.append({
                "rule_id": rule_id,
                "severity": str(item.get("severity", "")).strip().lower(),
                "title": str(item.get("title", "")).strip(),
            })
        elif isinstance(item, str):
            rule_id = item.strip()
            if rule_id:
                normalized.append({"rule_id": rule_id, "severity": "", "title": ""})

    return normalized


def graph_completeness_score(*, task_count: Any, total_edges: Any, rule_ids: set[str]) -> tuple[float | None, bool]:
    """
    Return a conservative graph-completeness score and missing-dependency flag.

    A multi-task workflow with no detected edges should not receive full credit
    for static sustainability, because apparent parallelism may be an artifact
    of missing dependency structure.
    """
    try:
        tasks = int(float(task_count))
    except (TypeError, ValueError):
        return None, False

    try:
        edges = int(float(total_edges))
    except (TypeError, ValueError):
        edges = 0

    missing_dependencies = (
        "NO_DEPENDENCIES_DETECTED" in rule_ids
        or (tasks >= 3 and edges == 0)
    )
    return (0.0 if missing_dependencies else 1.0), missing_dependencies


def flatten_pisces_report(report: dict[str, Any]) -> dict[str, Any]:
    """
    Extract key metrics from a PISCES unified report JSON into a flat dict.
    """
    out: dict[str, Any] = {}

    # ── Workflow metadata ────────────────────────────────────────────────────
    wf = report.get("workflow", {}) or {}
    out["wf_path"] = wf.get("path", "")
    out["wf_name"] = wf.get("name", "")
    out["wf_orchestrator_detected"] = wf.get("orchestrator", "unknown")
    out["wf_runtime_supported"] = wf.get("runtime_supported", False)

    # ── Carbon tracking config ───────────────────────────────────────────────
    ct = report.get("carbon_tracking", {}) or {}
    out["carbon_enabled"] = ct.get("enabled", False)
    out["carbon_country_iso"] = ct.get("country_iso", "")
    out["carbon_scale_factor"] = ct.get("scale_factor", 1.0)

    # ── Errors and warnings ──────────────────────────────────────────────────
    errors = report.get("errors", []) or []
    warnings = report.get("warnings", []) or []
    out["report_errors_count"] = len(errors)
    out["report_warnings_count"] = len(warnings)
    out["report_error_codes"] = "|".join(e.get("code", "") for e in errors)

    # ── Energy block ─────────────────────────────────────────────────────────
    energy = report.get("energy", {}) or {}

    # Evidence
    evidence = energy.get("evidence", {}) or {}
    out["evidence_measurement_kind"] = evidence.get("measurement_kind", "")
    out["evidence_confidence"] = evidence.get("confidence", "")
    out["evidence_production_equivalent"] = evidence.get("production_equivalent", False)
    out["evidence_data_source"] = evidence.get("data_source", "")
    out["evidence_execution_adapter"] = evidence.get("execution_adapter", "")
    out["evidence_limitations"] = "|".join(evidence.get("limitations", []) or [])

    # Mode used
    out["energy_mode_used"] = energy.get("mode_used", "")

    # ── Heuristic (eco-design rules) ────────────────────────────────────────
    heuristic = energy.get("heuristic", {}) or {}

    # Rules: {"rule_count": N, "rules": [{"rule_id": "...", ...}, ...]}
    rules_wrapper = heuristic.get("rules", {}) or {}
    if isinstance(rules_wrapper, dict):
        fired_rules = normalize_fired_rules(rules_wrapper.get("rules", []) or [])
        out["eco_rules_total"] = rules_wrapper.get("rule_count", len(fired_rules))
    else:
        fired_rules = []
        out["eco_rules_total"] = 0
    out["eco_rules_major"] = sum(1 for r in fired_rules if r.get("severity") == "major")
    out["eco_rules_minor"] = sum(1 for r in fired_rules if r.get("severity") == "minor")
    out["eco_rules_info"] = sum(1 for r in fired_rules if r.get("severity") == "info")
    out["eco_rule_ids"] = "|".join(r["rule_id"] for r in fired_rules)
    out["eco_rule_severities"] = "|".join(r.get("severity", "") for r in fired_rules)

    # Specific eco-rule flags (check if rule ID appears in the list)
    rule_ids_set = {r["rule_id"] for r in fired_rules}
    for rule_id in RULE_IDS:
        out[f"has_{rule_id}"] = rule_id in rule_ids_set

    # Structural metrics from heuristic.metrics
    metrics = heuristic.get("metrics", {}) or {}
    parallelism_index = metrics.get("parallelism_index")
    out["sustainability_index"] = parallelism_index  # raw static proxy
    out["parallelism_index"] = parallelism_index
    out["fan_out_max"] = metrics.get("max_fan_out")
    out["task_count"] = metrics.get("total_tasks")
    out["total_edges"] = metrics.get("total_edges")
    out["critical_path_length"] = metrics.get("critical_path_length")
    out["max_parallel_width"] = metrics.get("max_parallel_width")
    out["sequential_bottleneck_ratio"] = metrics.get("sequential_bottleneck_ratio")
    graph_score, missing_dependencies = graph_completeness_score(
        task_count=out["task_count"],
        total_edges=out["total_edges"],
        rule_ids=rule_ids_set,
    )
    out["graph_completeness_score"] = graph_score
    out["missing_dependencies_penalty"] = missing_dependencies
    if parallelism_index is not None and graph_score is not None:
        out["dependency_adjusted_sustainability_index"] = float(parallelism_index) * graph_score
    else:
        out["dependency_adjusted_sustainability_index"] = None

    # ── Attempts ─────────────────────────────────────────────────────────────
    attempts = energy.get("attempts", []) or []
    out["attempts_count"] = len(attempts)
    attempt_statuses = []
    for att in attempts:
        tier = att.get("tier", "")
        st = att.get("status", "")
        attempt_statuses.append(f"{tier}={st}")
    out["attempts_summary"] = "|".join(attempt_statuses)

    # Any attempt succeeded?
    out["any_runtime_attempt_ok"] = any(
        att.get("status") == "success" for att in attempts
        if att.get("tier") not in ("static", "static_heuristic")
    )

    # ── Measurements ─────────────────────────────────────────────────────────
    measurements = energy.get("measurements", {}) or {}

    # Import/build
    ib = measurements.get("import_build", {}) or {}
    ib_ep = ib.get("energy_profile", {}) or {}
    out["import_energy_kwh"] = ib_ep.get("energy_consumed_kwh")
    out["import_emissions_kgco2eq"] = ib_ep.get("emissions_kgco2eq")
    out["import_duration_s"] = ib.get("duration_s")

    # Runtime
    runtime = measurements.get("runtime", {}) or {}
    rt_ep = runtime.get("energy_profile", {}) or {}
    out["runtime_energy_kwh"] = rt_ep.get("energy_consumed_kwh")
    out["runtime_emissions_kgco2eq"] = rt_ep.get("emissions_kgco2eq")
    out["runtime_duration_s"] = runtime.get("duration_s")
    out["runtime_rows_processed"] = runtime.get("rows_processed")
    out["runtime_tasks_exercised"] = runtime.get("tasks_exercised")
    # Compute energy per 1k rows
    rwh = rt_ep.get("energy_consumed_kwh")
    rows = runtime.get("rows_processed")
    if rwh is not None and rows and rows > 0:
        out["runtime_energy_per_1k_rows_kwh"] = (rwh / rows) * 1000
    else:
        out["runtime_energy_per_1k_rows_kwh"] = None

    # Estimate
    estimate = measurements.get("estimate", {}) or {}
    out["estimate_scenario_name"] = estimate.get("scenario_name", "")
    out["estimate_per_run_energy_kwh"] = estimate.get("per_run_energy_kwh")
    out["estimate_yearly_energy_kwh"] = estimate.get("yearly_energy_kwh")
    out["estimate_yearly_emissions_kgco2eq"] = estimate.get("yearly_emissions_kgco2eq")

    # ── Metadata ─────────────────────────────────────────────────────────────
    meta = report.get("metadata", {}) or {}
    out["pisces_duration_s"] = meta.get("duration_s")
    out["knowledge_pack_mode"] = meta.get("knowledge_pack_mode", "")

    # Report metadata
    out["report_schema_version"] = report.get("report_schema_version", "")
    out["report_timestamp"] = report.get("timestamp", "")

    return out


def extract_experiment_id_from_path(report_path: Path) -> str:
    """Extract experiment_id from the report filename."""
    return report_path.stem  # e.g., "screening_screening01_00001"


def main() -> None:
    parser = argparse.ArgumentParser(
        description="Flatten PISCES reports into a structured CSV."
    )
    parser.add_argument("--out", type=str, default=None,
                        help="Output CSV path (default: results/screening01/pisces_metrics_flat.csv)")
    args = parser.parse_args()

    out_path = Path(args.out) if args.out else (RESULTS_ROOT / "pisces_metrics_flat.csv")

    # Collect all PISCES reports
    rows: list[dict[str, Any]] = []

    for route_family in ("direct", "mediated"):
        route_dir = PISCES_REPORTS_DIR / route_family
        if not route_dir.is_dir():
            print(f"  [WARN] No reports found for {route_family} at {route_dir}")
            continue

        for report_path in sorted(route_dir.glob("*.json")):
            experiment_id = extract_experiment_id_from_path(report_path)
            report = read_json_if_exists(report_path)
            if not isinstance(report, dict):
                print(f"  [SKIP] {report_path}: not a valid JSON object")
                continue

            flat = flatten_pisces_report(report)
            flat["experiment_id"] = experiment_id
            flat["route_family"] = route_family
            flat["pisces_report_path"] = str(report_path)
            rows.append(flat)

    if not rows:
        print("No PISCES reports found. Run 01_run_pisces_evaluation.py first.")
        return

    # Define output columns (stable order)
    fieldnames = [
        "experiment_id",
        "route_family",
        "wf_path",
        "wf_name",
        "wf_orchestrator_detected",
        "wf_runtime_supported",
        "carbon_enabled",
        "carbon_country_iso",
        "carbon_scale_factor",
        "report_errors_count",
        "report_warnings_count",
        "report_error_codes",
        "evidence_measurement_kind",
        "evidence_confidence",
        "evidence_production_equivalent",
        "evidence_data_source",
        "evidence_execution_adapter",
        "evidence_limitations",
        "energy_mode_used",
        "eco_rules_total",
        "eco_rules_major",
        "eco_rules_minor",
        "eco_rules_info",
        "eco_rule_ids",
        "eco_rule_severities",
        "has_SENSOR_POKE_MODE",
        "has_DEEP_SEQUENTIAL_CHAIN",
        "has_HIGH_XCOM_INTENSITY",
        "has_HIGH_FREQUENCY_HEAVY_COMPUTE",
        "has_LARGE_FAN_OUT",
        "has_NO_DEPENDENCIES_DETECTED",
        "has_SPEC_CODE_EDGE_MISMATCH",
        "sustainability_index",
        "parallelism_index",
        "fan_out_max",
        "task_count",
        "total_edges",
        "critical_path_length",
        "max_parallel_width",
        "sequential_bottleneck_ratio",
        "graph_completeness_score",
        "missing_dependencies_penalty",
        "dependency_adjusted_sustainability_index",
        "attempts_count",
        "attempts_summary",
        "any_runtime_attempt_ok",
        "import_energy_kwh",
        "import_emissions_kgco2eq",
        "import_duration_s",
        "runtime_energy_kwh",
        "runtime_emissions_kgco2eq",
        "runtime_duration_s",
        "runtime_rows_processed",
        "runtime_tasks_exercised",
        "runtime_energy_per_1k_rows_kwh",
        "estimate_scenario_name",
        "estimate_per_run_energy_kwh",
        "estimate_yearly_energy_kwh",
        "estimate_yearly_emissions_kgco2eq",
        "pisces_duration_s",
        "knowledge_pack_mode",
        "report_schema_version",
        "report_timestamp",
        "pisces_report_path",
    ]

    write_csv_rows(out_path, rows, fieldnames)
    print(f"Flattened {len(rows)} PISCES reports → {out_path}")

    # Quick summary
    direct_count = sum(1 for r in rows if r["route_family"] == "direct")
    mediated_count = sum(1 for r in rows if r["route_family"] == "mediated")
    print(f"  Direct:   {direct_count} reports")
    print(f"  Mediated: {mediated_count} reports")
    print(f"  With eco rules: {sum(1 for r in rows if r['eco_rules_total'] and r['eco_rules_total'] > 0)}")
    print(f"  With runtime energy: {sum(1 for r in rows if r['runtime_energy_kwh'] is not None)}")
    print(f"  With import carbon: {sum(1 for r in rows if r['import_emissions_kgco2eq'] is not None)}")


if __name__ == "__main__":
    main()
