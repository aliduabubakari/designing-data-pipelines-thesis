#!/usr/bin/env python3
"""
03_merge_with_orcheval.py — Merge PISCES sustainability metrics with Ch10
generation records and orcheval execution scores into a unified dataset.

Produces the full analysis dataset:
    results/screening01/full_dataset.csv

Usage:
    python scripts/03_merge_with_orcheval.py [--out results/screening01/full_dataset.csv]
"""
from __future__ import annotations

import argparse
import sys
from pathlib import Path
from typing import Any

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "scripts"))

from _common import (
    RESULTS_ROOT,
    load_evaluation_records,
    load_generation_records,
    read_csv_rows,
    truthy,
    write_csv_rows,
)


def extract_token_usage(gen_rec: dict[str, Any]) -> dict[str, Any]:
    """Extract token usage from generation metadata."""
    out: dict[str, Any] = {
        "gen_input_tokens": None,
        "gen_output_tokens": None,
        "gen_total_tokens": None,
        "gen_token_source": "",
    }

    gen_meta = gen_rec.get("generation_metadata", {})
    if isinstance(gen_meta, dict):
        tu = gen_meta.get("token_usage", {}) or {}
        out["gen_input_tokens"] = tu.get("input_tokens")
        out["gen_output_tokens"] = tu.get("output_tokens")
        out["gen_token_source"] = tu.get("token_count_source", "")

    # Also try top-level generator_payload
    payload = gen_rec.get("generator_payload", {}) or {}
    if isinstance(payload, dict):
        # mediated records sometimes have token info in generator_payload
        gen_info = payload.get("generation_metadata", {}) or payload.get("token_usage_summary", {}) or {}
        if isinstance(gen_info, dict):
            tu2 = gen_info.get("token_usage", {}) or {}
            if out["gen_input_tokens"] is None:
                out["gen_input_tokens"] = tu2.get("input_tokens") or gen_info.get("gen_input_tokens")
            if out["gen_output_tokens"] is None:
                out["gen_output_tokens"] = tu2.get("output_tokens") or gen_info.get("gen_output_tokens")

    # Compute total
    if out["gen_input_tokens"] is not None and out["gen_output_tokens"] is not None:
        out["gen_total_tokens"] = out["gen_input_tokens"] + out["gen_output_tokens"]

    return out


def parse_float(value: Any) -> float | None:
    if value is None:
        return None
    text = str(value).strip()
    if not text or text.lower() in {"none", "null", "nan"}:
        return None
    try:
        return float(text)
    except (TypeError, ValueError):
        return None


def add_validity_adjusted_fields(row: dict[str, Any]) -> None:
    """
    Add derived sustainability fields that combine raw PISCES metrics with
    dependency completeness and executable-workflow viability.
    """
    raw_sustainability = parse_float(row.get("pisces_sustainability_index"))
    combined_score = parse_float(row.get("eval_combined_score"))
    static_score = parse_float(row.get("eval_static_score"))
    compliance_score = parse_float(row.get("eval_compliance_score"))
    graph_score = parse_float(row.get("pisces_graph_completeness_score"))
    if graph_score is None:
        graph_score = 1.0

    executable = truthy(row.get("eval_passed_executable"))
    runtime_ok = truthy(row.get("pisces_any_runtime_attempt_ok"))
    missing_dependencies = truthy(row.get("pisces_missing_dependencies_penalty"))

    row["analysis_executable_score"] = 1.0 if executable else 0.0
    row["analysis_runtime_measured_score"] = 1.0 if runtime_ok else 0.0
    row["analysis_graph_complete_score"] = graph_score
    row["analysis_dependency_missing"] = missing_dependencies
    row["analysis_complete_executable"] = executable and graph_score > 0

    if raw_sustainability is None:
        row["analysis_dependency_adjusted_sustainability"] = None
        row["analysis_executable_adjusted_sustainability"] = None
        row["analysis_orcheval_adjusted_sustainability"] = None
        row["analysis_static_compliance_adjusted_sustainability"] = None
        row["analysis_sustainable_yield_score"] = 0.0
        return

    dependency_adjusted = raw_sustainability * graph_score
    executable_adjusted = raw_sustainability * (1.0 if executable else 0.0)
    orcheval_adjusted = (
        raw_sustainability
        * (1.0 if executable else 0.0)
        * ((combined_score or 0.0) / 10.0)
    )
    static_compliance_adjusted = (
        raw_sustainability
        * (1.0 if executable else 0.0)
        * ((static_score or 0.0) / 10.0)
        * ((compliance_score or 0.0) / 10.0)
    )
    sustainable_yield = raw_sustainability * graph_score * (1.0 if executable else 0.0)

    row["analysis_dependency_adjusted_sustainability"] = dependency_adjusted
    row["analysis_executable_adjusted_sustainability"] = executable_adjusted
    row["analysis_orcheval_adjusted_sustainability"] = orcheval_adjusted
    row["analysis_static_compliance_adjusted_sustainability"] = static_compliance_adjusted
    row["analysis_sustainable_yield_score"] = sustainable_yield


def main() -> None:
    parser = argparse.ArgumentParser(
        description="Merge PISCES metrics with generation records and orcheval scores."
    )
    parser.add_argument("--out", type=str, default=None,
                        help="Output CSV path (default: results/screening01/full_dataset.csv)")
    parser.add_argument("--pisces-csv", type=str, default=None,
                        help="PISCES flat CSV path (default: results/screening01/pisces_metrics_flat.csv)")
    args = parser.parse_args()

    out_path = Path(args.out) if args.out else (RESULTS_ROOT / "full_dataset.csv")
    pisces_csv = Path(args.pisces_csv) if args.pisces_csv else (RESULTS_ROOT / "pisces_metrics_flat.csv")

    # ── Load PISCES metrics ──────────────────────────────────────────────────
    if not pisces_csv.exists():
        print(f"PISCES metrics CSV not found: {pisces_csv}")
        print("Run 02_aggregate_results.py first.")
        return

    pisces_rows = read_csv_rows(pisces_csv)
    pisces_by_id: dict[str, dict[str, str]] = {}
    for row in pisces_rows:
        eid = row.get("experiment_id", "")
        if eid:
            pisces_by_id[eid] = row
    print(f"Loaded {len(pisces_by_id)} PISCES metric rows")

    # ── Load generation records ─────────────────────────────────────────────
    gen_records = load_generation_records()
    gen_by_id: dict[str, dict[str, Any]] = {}
    for rec in gen_records:
        eid = str(rec.get("experiment_id", ""))
        if eid:
            gen_by_id[eid] = rec
    print(f"Loaded {len(gen_by_id)} generation records")

    # ── Load orcheval evaluation records ────────────────────────────────────
    eval_records = load_evaluation_records()
    eval_by_id: dict[str, dict[str, Any]] = {}
    for rec in eval_records:
        eid = str(rec.get("experiment_id", ""))
        if eid:
            eval_by_id[eid] = rec
    print(f"Loaded {len(eval_by_id)} evaluation records")

    # ── Merge ────────────────────────────────────────────────────────────────
    merged_rows: list[dict[str, Any]] = []
    all_eids = set(pisces_by_id.keys()) | set(gen_by_id.keys()) | set(eval_by_id.keys())

    for eid in sorted(all_eids):
        row: dict[str, Any] = {"experiment_id": eid}

        # Generation record fields
        gen = gen_by_id.get(eid, {})
        row["route_family"] = str(gen.get("route_family", ""))
        row["phase"] = str(gen.get("phase", ""))
        row["run_id"] = str(gen.get("run_id", ""))
        row["target"] = str(gen.get("target", ""))
        row["target_version"] = str(gen.get("target_version", ""))
        row["method_id"] = str(gen.get("method_id", ""))
        row["model_id"] = str(gen.get("model_id", ""))
        row["pipeline_id"] = str(gen.get("pipeline_id", ""))
        row["replicate"] = str(gen.get("replicate", "1"))
        row["gen_status"] = str(gen.get("status", ""))
        row["gen_duration_s"] = gen.get("duration_s")
        row["gen_exit_code"] = gen.get("generator_exit_code")
        row["gen_timed_out"] = gen.get("timed_out", False)
        row["gen_started_at"] = str(gen.get("started_at", ""))
        row["gen_finished_at"] = str(gen.get("finished_at", ""))
        row["gen_artifact_file"] = str(gen.get("artifact_file", ""))

        # Token usage from generation metadata
        tokens = extract_token_usage(gen)
        row["gen_input_tokens"] = tokens["gen_input_tokens"]
        row["gen_output_tokens"] = tokens["gen_output_tokens"]
        row["gen_total_tokens"] = tokens["gen_total_tokens"]
        row["gen_token_source"] = tokens["gen_token_source"]

        # Orcheval evaluation fields
        evl = eval_by_id.get(eid, {})
        row["eval_status"] = str(evl.get("status", ""))
        row["eval_passed_executable"] = evl.get("passed_executable")
        row["eval_combined_score"] = evl.get("combined_score")
        row["eval_static_score"] = evl.get("static_score")
        row["eval_compliance_score"] = evl.get("compliance_score")
        row["eval_error_message"] = str(evl.get("error_message", ""))
        row["eval_duration_s"] = evl.get("duration_s")

        # PISCES fields
        pisces = pisces_by_id.get(eid, {})
        for key, val in pisces.items():
            if key not in ("experiment_id", "route_family"):
                row[f"pisces_{key}"] = val

        add_validity_adjusted_fields(row)

        merged_rows.append(row)

    # ── Define output columns ────────────────────────────────────────────────
    fieldnames = [
        # Identity
        "experiment_id", "route_family", "phase", "run_id",
        # Target
        "target", "target_version", "method_id", "model_id", "pipeline_id", "replicate",
        # Generation
        "gen_status", "gen_duration_s", "gen_exit_code", "gen_timed_out",
        "gen_started_at", "gen_finished_at", "gen_artifact_file",
        "gen_input_tokens", "gen_output_tokens", "gen_total_tokens", "gen_token_source",
        # Orcheval
        "eval_status", "eval_passed_executable", "eval_combined_score",
        "eval_static_score", "eval_compliance_score",
        "eval_error_message", "eval_duration_s",
        # PISCES — evidence
        "pisces_wf_orchestrator_detected", "pisces_wf_runtime_supported",
        "pisces_carbon_enabled", "pisces_carbon_country_iso", "pisces_carbon_scale_factor",
        "pisces_report_errors_count", "pisces_report_warnings_count",
        "pisces_evidence_measurement_kind", "pisces_evidence_confidence",
        "pisces_evidence_production_equivalent", "pisces_evidence_data_source",
        "pisces_evidence_execution_adapter",
        "pisces_energy_mode_used",
        # PISCES — eco-design rules
        "pisces_eco_rules_total", "pisces_eco_rules_major", "pisces_eco_rules_minor",
        "pisces_eco_rules_info", "pisces_eco_rule_ids", "pisces_eco_rule_severities",
        "pisces_has_SENSOR_POKE_MODE", "pisces_has_DEEP_SEQUENTIAL_CHAIN",
        "pisces_has_HIGH_XCOM_INTENSITY", "pisces_has_HIGH_FREQUENCY_HEAVY_COMPUTE",
        "pisces_has_LARGE_FAN_OUT", "pisces_has_NO_DEPENDENCIES_DETECTED",
        "pisces_has_SPEC_CODE_EDGE_MISMATCH",
        # PISCES — structural
        "pisces_sustainability_index", "pisces_parallelism_index",
        "pisces_fan_out_max", "pisces_task_count", "pisces_total_edges",
        "pisces_critical_path_length", "pisces_max_parallel_width",
        "pisces_sequential_bottleneck_ratio", "pisces_graph_completeness_score",
        "pisces_missing_dependencies_penalty",
        "pisces_dependency_adjusted_sustainability_index",
        # Analysis — validity-adjusted
        "analysis_executable_score", "analysis_runtime_measured_score",
        "analysis_graph_complete_score", "analysis_dependency_missing",
        "analysis_complete_executable",
        "analysis_dependency_adjusted_sustainability",
        "analysis_executable_adjusted_sustainability",
        "analysis_orcheval_adjusted_sustainability",
        "analysis_static_compliance_adjusted_sustainability",
        "analysis_sustainable_yield_score",
        # PISCES — attempts
        "pisces_attempts_count", "pisces_attempts_summary",
        "pisces_any_runtime_attempt_ok",
        # PISCES — energy measurements
        "pisces_import_energy_kwh", "pisces_import_emissions_kgco2eq", "pisces_import_duration_s",
        "pisces_runtime_energy_kwh", "pisces_runtime_emissions_kgco2eq",
        "pisces_runtime_duration_s", "pisces_runtime_rows_processed",
        "pisces_runtime_tasks_exercised", "pisces_runtime_energy_per_1k_rows_kwh",
        # PISCES — estimates
        "pisces_estimate_scenario_name", "pisces_estimate_per_run_energy_kwh",
        "pisces_estimate_yearly_energy_kwh", "pisces_estimate_yearly_emissions_kgco2eq",
        # PISCES — metadata
        "pisces_duration_s", "pisces_knowledge_pack_mode",
        "pisces_report_schema_version", "pisces_report_timestamp",
        "pisces_pisces_report_path",
    ]

    write_csv_rows(out_path, merged_rows, fieldnames)
    print(f"\nMerged {len(merged_rows)} rows → {out_path}")

    # Summary
    direct_rows = [r for r in merged_rows if r["route_family"] == "direct"]
    mediated_rows = [r for r in merged_rows if r["route_family"] == "mediated"]
    with_pisces = [r for r in merged_rows if r.get("pisces_eco_rules_total") is not None]
    with_orcheval = [r for r in merged_rows if r.get("eval_combined_score") is not None]
    with_both = [r for r in merged_rows
                 if r.get("pisces_eco_rules_total") is not None
                 and r.get("eval_combined_score") is not None]

    print(f"  Direct rows:   {len(direct_rows)}")
    print(f"  Mediated rows: {len(mediated_rows)}")
    print(f"  With PISCES data:    {len(with_pisces)}")
    print(f"  With orcheval data:  {len(with_orcheval)}")
    print(f"  With both:           {len(with_both)}")


if __name__ == "__main__":
    main()
