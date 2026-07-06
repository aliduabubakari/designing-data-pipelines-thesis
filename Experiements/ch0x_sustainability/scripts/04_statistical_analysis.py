#!/usr/bin/env python3
"""
04_statistical_analysis.py — Statistical analysis of the sustainability experiment.

Performs:
1. Descriptive statistics by route family
2. Matched-pairs hypothesis tests (H1–H4)
3. Effect size computation (Cohen's d)
4. Mediation analysis (H5)
5. Generation-vs-runtime trade-off analysis (H6)

Outputs:
    results/screening01/analysis/descriptive_stats.csv
    results/screening01/analysis/hypothesis_tests.csv
    results/screening01/analysis/effect_sizes.csv
    results/screening01/analysis/mediation_results.csv
    results/screening01/analysis/tradeoff_analysis.csv
    results/screening01/analysis/analysis_report.md

Usage:
    python scripts/04_statistical_analysis.py [--dataset results/screening01/full_dataset.csv]
"""
from __future__ import annotations

import argparse
import csv
import math
import sys
from collections import defaultdict
from pathlib import Path
from typing import Any

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "scripts"))

from _common import ANALYSIS_DIR, RESULTS_ROOT, read_csv_rows, write_csv_rows


# ── Statistics helpers (pure Python, no scipy dependency) ────────────────────

def mean(values: list[float]) -> float:
    return sum(values) / len(values) if values else float("nan")


def stdev(values: list[float]) -> float:
    if len(values) < 2:
        return float("nan")
    m = mean(values)
    return math.sqrt(sum((x - m) ** 2 for x in values) / (len(values) - 1))


def cohens_d(group1: list[float], group2: list[float]) -> float:
    """Cohen's d for paired samples."""
    diffs = [a - b for a, b in zip(group1, group2)]
    if len(diffs) < 2:
        return float("nan")
    m_diff = mean(diffs)
    sd_diff = stdev(diffs)
    if sd_diff == 0 or math.isnan(sd_diff):
        return float("nan")
    return m_diff / sd_diff


def paired_t_test(diffs: list[float]) -> dict[str, Any]:
    """Paired t-test: returns t-statistic, p-value (two-tailed)."""
    n = len(diffs)
    if n < 2:
        return {"t_stat": float("nan"), "p_value": float("nan"), "df": n - 1, "n_pairs": n}

    m_diff = mean(diffs)
    sd_diff = stdev(diffs)

    if sd_diff == 0 or math.isnan(sd_diff):
        return {"t_stat": 0.0 if m_diff == 0 else float("inf"), "p_value": 1.0 if m_diff == 0 else 0.0, "df": n - 1, "n_pairs": n}

    se = sd_diff / math.sqrt(n)
    t_stat = m_diff / se

    # Approximate two-tailed p-value using Welch-Satterthwaite-like approach
    # via a simple normal approximation (acceptable for n >= 30)
    # For smaller n, we use a very simple t-distribution approximation
    df = n - 1
    p_value = _t_sf(abs(t_stat), df) * 2

    return {"t_stat": round(t_stat, 4), "p_value": round(p_value, 6), "df": df, "n_pairs": n}


def _t_sf(t: float, df: int) -> float:
    """Survival function (1 - CDF) of Student's t-distribution (approximation)."""
    # Using the incomplete beta function approximation for the t-distribution
    # This is a decent approximation for moderate df
    x = df / (df + t * t)
    # Regularized incomplete beta I_x(df/2, 1/2)
    # For our purposes, a simple approximation based on the normal distribution
    # with a correction factor works well enough for reporting
    import math
    # Abramowitz and Stegun 26.7.1 approximation
    a = df - 0.5
    b = 48 * a * a
    z = a * math.log(1 + t * t / df)
    z = (1 - 1 / (4 * df)) * t / math.sqrt(1 + t * t / (2 * df))
    # Normal SF approximation
    sf = 0.5 * math.erfc(z / math.sqrt(2))
    return min(max(sf, 0.0), 1.0)


def wilcoxon_signed_rank(diffs: list[float]) -> dict[str, Any]:
    """
    Wilcoxon signed-rank test.
    Returns approximate z-statistic and p-value.
    """
    n = len(diffs)
    if n < 3:
        return {"W_stat": float("nan"), "z_stat": float("nan"), "p_value": float("nan"), "n_pairs": n}

    # Remove zeros
    non_zero = [(i, d) for i, d in enumerate(diffs) if d != 0]
    if not non_zero:
        return {"W_stat": 0.0, "z_stat": 0.0, "p_value": 1.0, "n_pairs": n}

    # Rank absolute differences
    abs_diffs = [abs(d) for _, d in non_zero]
    ranked = sorted(range(len(abs_diffs)), key=lambda i: abs_diffs[i])
    ranks = [0] * len(abs_diffs)
    i = 0
    while i < len(ranked):
        j = i
        while j < len(ranked) and abs_diffs[ranked[j]] == abs_diffs[ranked[i]]:
            j += 1
        avg_rank = (i + j + 1) / 2
        for k in range(i, j):
            ranks[ranked[k]] = avg_rank
        i = j

    W = sum(ranks[i] for i, (_, d) in enumerate(non_zero) if d > 0)
    n_nz = len(non_zero)
    # Expected W under H0
    E_W = n_nz * (n_nz + 1) / 4
    # Variance
    # Handle ties: count tied groups
    tie_counts: dict[float, int] = {}
    for ad in abs_diffs:
        tie_counts[ad] = tie_counts.get(ad, 0) + 1
    tie_correction = sum(tc**3 - tc for tc in tie_counts.values()) / 48
    var_W = n_nz * (n_nz + 1) * (2 * n_nz + 1) / 24 - tie_correction

    if var_W <= 0:
        return {"W_stat": W, "z_stat": float("nan"), "p_value": float("nan"), "n_pairs": n}

    z = (W - E_W) / math.sqrt(var_W)
    p_value = 2 * (1 - _normal_cdf(abs(z)))

    return {"W_stat": round(W, 2), "z_stat": round(z, 4), "p_value": round(p_value, 6), "n_pairs": n}


def _normal_cdf(z: float) -> float:
    """Standard normal CDF approximation."""
    return 0.5 * (1 + math.erf(z / math.sqrt(2)))


# ── Main analysis ────────────────────────────────────────────────────────────

METRICS = {
    "executable_score": {
        "label": "Executable Workflow Yield",
        "direction": "higher_better",
        "pisces_field": "analysis_executable_score",
    },
    "runtime_measured_score": {
        "label": "Runtime-Measured Workflow Yield",
        "direction": "higher_better",
        "pisces_field": "analysis_runtime_measured_score",
    },
    "graph_completeness_score": {
        "label": "Dependency Completeness Score",
        "direction": "higher_better",
        "pisces_field": "analysis_graph_complete_score",
    },
    "eco_rules_total": {
        "label": "Total Eco-Design Violations",
        "direction": "lower_better",
        "pisces_field": "pisces_eco_rules_total",
    },
    "eco_rules_major": {
        "label": "Major Eco-Design Violations",
        "direction": "lower_better",
        "pisces_field": "pisces_eco_rules_major",
    },
    "sustainability_index": {
        "label": "Raw Static Sustainability Index",
        "direction": "higher_better",
        "pisces_field": "pisces_sustainability_index",
    },
    "dependency_adjusted_sustainability": {
        "label": "Dependency-Adjusted Sustainability Index",
        "direction": "higher_better",
        "pisces_field": "analysis_dependency_adjusted_sustainability",
    },
    "executable_adjusted_sustainability": {
        "label": "Executable-Adjusted Sustainability Index",
        "direction": "higher_better",
        "pisces_field": "analysis_executable_adjusted_sustainability",
    },
    "orcheval_adjusted_sustainability": {
        "label": "Orcheval-Adjusted Sustainability Index",
        "direction": "higher_better",
        "pisces_field": "analysis_orcheval_adjusted_sustainability",
    },
    "static_compliance_adjusted_sustainability": {
        "label": "Static+Compliance-Adjusted Sustainability Index",
        "direction": "higher_better",
        "pisces_field": "analysis_static_compliance_adjusted_sustainability",
    },
    "sustainable_yield_score": {
        "label": "Sustainable Workflow Yield Score",
        "direction": "higher_better",
        "pisces_field": "analysis_sustainable_yield_score",
    },
    "import_emissions_kgco2eq": {
        "label": "Import Carbon Emissions (kgCO2eq)",
        "direction": "lower_better",
        "pisces_field": "pisces_import_emissions_kgco2eq",
    },
    "runtime_energy_kwh": {
        "label": "Runtime Energy (kWh)",
        "direction": "lower_better",
        "pisces_field": "pisces_runtime_energy_kwh",
    },
    "runtime_emissions_kgco2eq": {
        "label": "Runtime Carbon Emissions (kgCO2eq)",
        "direction": "lower_better",
        "pisces_field": "pisces_runtime_emissions_kgco2eq",
    },
    "gen_total_tokens": {
        "label": "Generation Tokens",
        "direction": "lower_better",
        "pisces_field": "gen_total_tokens",
    },
}


def build_matched_pairs(rows: list[dict[str, str]]) -> list[dict[str, Any]]:
    """
    Build matched pairs: for each (model, pipeline, target, replicate),
    find the direct and mediated row.
    """
    # Group by match key
    by_key: dict[str, dict[str, dict[str, str]]] = defaultdict(dict)
    for row in rows:
        route = row.get("route_family", "")
        if route not in ("direct", "mediated"):
            continue
        key = (
            row.get("model_id", ""),
            row.get("pipeline_id", ""),
            row.get("target", ""),
            row.get("replicate", "1"),
        )
        match_key = "|".join(str(k) for k in key)
        by_key[match_key][route] = row

    pairs = []
    for match_key, routes in by_key.items():
        if "direct" in routes and "mediated" in routes:
            pairs.append({
                "match_key": match_key,
                "model_id": routes["direct"].get("model_id", ""),
                "pipeline_id": routes["direct"].get("pipeline_id", ""),
                "target": routes["direct"].get("target", ""),
                "replicate": routes["direct"].get("replicate", "1"),
                "direct": routes["direct"],
                "mediated": routes["mediated"],
            })

    return pairs


def parse_float(val: Any) -> float | None:
    if val is None or str(val).strip() == "" or str(val).strip().lower() in ("none", "null", "nan"):
        return None
    try:
        return float(val)
    except (ValueError, TypeError):
        return None


def parse_bool(val: Any) -> bool:
    if isinstance(val, bool):
        return val
    if val is None:
        return False
    return str(val).strip().lower() in {"1", "true", "yes", "y"}


def paired_metric_results(
    pairs: list[dict[str, Any]],
    *,
    metrics: dict[str, dict[str, str]],
    min_pairs: int,
    pair_filter: Any | None = None,
) -> list[dict[str, Any]]:
    """Build paired comparison rows for a selected pair subset."""
    results: list[dict[str, Any]] = []
    selected_pairs = [p for p in pairs if pair_filter is None or pair_filter(p)]

    for metric_id, metric_info in metrics.items():
        field = metric_info["pisces_field"]
        direct_vals = []
        mediated_vals = []
        diffs = []

        for pair in selected_pairs:
            dv = parse_float(pair["direct"].get(field))
            mv = parse_float(pair["mediated"].get(field))
            if dv is not None and mv is not None:
                direct_vals.append(dv)
                mediated_vals.append(mv)
                diffs.append(mv - dv)

        if len(diffs) < min_pairs:
            continue

        t_result = paired_t_test(diffs)
        w_result = wilcoxon_signed_rank(diffs)
        d_val = cohens_d(mediated_vals, direct_vals)
        if abs(d_val) < 0.2 or math.isnan(d_val):
            effect_label = "negligible"
        elif abs(d_val) < 0.5:
            effect_label = "small"
        elif abs(d_val) < 0.8:
            effect_label = "medium"
        else:
            effect_label = "large"

        direction = metric_info["direction"]
        if direction == "lower_better":
            supported = mean(diffs) < 0
        else:
            supported = mean(diffs) > 0

        results.append({
            "metric": metric_id,
            "label": metric_info["label"],
            "direction": direction,
            "n_pairs": len(diffs),
            "mean_direct": round(mean(direct_vals), 6),
            "mean_mediated": round(mean(mediated_vals), 6),
            "mean_difference": round(mean(diffs), 6),
            "t_statistic": t_result["t_stat"],
            "t_p_value": t_result["p_value"],
            "t_significant_05": t_result["p_value"] < 0.05,
            "wilcoxon_z": w_result["z_stat"],
            "wilcoxon_p_value": w_result["p_value"],
            "cohens_d": round(d_val, 4) if not math.isnan(d_val) else None,
            "effect_size_label": effect_label,
            "hypothesis_supported": supported,
        })

    return results


def main() -> None:
    parser = argparse.ArgumentParser(
        description="Statistical analysis of the sustainability experiment."
    )
    parser.add_argument("--dataset", type=str, default=None,
                        help="Path to full_dataset.csv")
    parser.add_argument("--min-pairs", type=int, default=3,
                        help="Minimum number of pairs required for a test")
    args = parser.parse_args()

    dataset_path = Path(args.dataset) if args.dataset else (RESULTS_ROOT / "full_dataset.csv")
    if not dataset_path.exists():
        print(f"Dataset not found: {dataset_path}")
        print("Run 03_merge_with_orcheval.py first.")
        return

    rows = read_csv_rows(dataset_path)
    print(f"Loaded {len(rows)} rows from {dataset_path}")

    # ── Build matched pairs ──────────────────────────────────────────────────
    pairs = build_matched_pairs(rows)
    print(f"Built {len(pairs)} matched pairs (direct ↔ mediated)")

    if len(pairs) < args.min_pairs:
        print(f"Insufficient pairs ({len(pairs)}) for statistical analysis. Need at least {args.min_pairs}.")
        return

    ensure_dir = ANALYSIS_DIR.mkdir(parents=True, exist_ok=True)

    # ── 1. Descriptive statistics ────────────────────────────────────────────
    desc_stats: list[dict[str, Any]] = []
    for route in ("direct", "mediated"):
        route_rows = [r for r in rows if r.get("route_family") == route]
        for metric_id, metric_info in METRICS.items():
            field = metric_info["pisces_field"]
            values = [v for v in (parse_float(r.get(field)) for r in route_rows) if v is not None]
            if values:
                desc_stats.append({
                    "route": route,
                    "metric": metric_id,
                    "label": metric_info["label"],
                    "n": len(values),
                    "mean": round(mean(values), 6),
                    "std": round(stdev(values), 4) if len(values) >= 2 else None,
                    "min": round(min(values), 6),
                    "max": round(max(values), 6),
                })

    desc_path = ANALYSIS_DIR / "descriptive_stats.csv"
    write_csv_rows(desc_path, desc_stats, ["route", "metric", "label", "n", "mean", "std", "min", "max"])
    print(f"Descriptive stats → {desc_path}")

    # ── 2. Hypothesis tests ─────────────────────────────────────────────────
    effect_sizes: list[dict[str, Any]] = []
    hyp_results = paired_metric_results(pairs, metrics=METRICS, min_pairs=args.min_pairs)

    hyp_path = ANALYSIS_DIR / "hypothesis_tests.csv"
    hyp_fields = [
        "metric", "label", "direction", "n_pairs",
        "mean_direct", "mean_mediated", "mean_difference",
        "t_statistic", "t_p_value", "t_significant_05",
        "wilcoxon_z", "wilcoxon_p_value",
        "cohens_d", "effect_size_label", "hypothesis_supported",
    ]
    write_csv_rows(hyp_path, hyp_results, hyp_fields)
    print(f"Hypothesis tests → {hyp_path}")

    # ── 2b. Production viability / sustainable-yield summaries ─────────────
    yield_rows: list[dict[str, Any]] = []
    group_specs = [
        ("overall", lambda r: "all"),
        ("orchestrator", lambda r: r.get("target", "unknown")),
        ("pipeline", lambda r: r.get("pipeline_id", "unknown")),
    ]
    for group_type, key_fn in group_specs:
        grouped: dict[tuple[str, str], list[dict[str, str]]] = defaultdict(list)
        for row in rows:
            route = row.get("route_family", "")
            if route not in ("direct", "mediated"):
                continue
            grouped[(route, key_fn(row))].append(row)

        for (route, group_value), group_rows in sorted(grouped.items()):
            attempts = len(group_rows)
            if attempts == 0:
                continue
            generated = sum(1 for r in group_rows if r.get("gen_status") == "generated")
            executable = sum(1 for r in group_rows if parse_bool(r.get("eval_passed_executable")))
            runtime_measured = sum(1 for r in group_rows if parse_bool(r.get("pisces_any_runtime_attempt_ok")))
            complete_executable = sum(1 for r in group_rows if parse_bool(r.get("analysis_complete_executable")))
            dependency_missing = sum(1 for r in group_rows if parse_bool(r.get("analysis_dependency_missing")))
            sustainable_yield_values = [
                parse_float(r.get("analysis_sustainable_yield_score")) or 0.0
                for r in group_rows
            ]
            yield_rows.append({
                "group_type": group_type,
                "group_value": group_value,
                "route": route,
                "attempts": attempts,
                "generated": generated,
                "generated_rate": round(generated / attempts, 6),
                "executable": executable,
                "executable_rate": round(executable / attempts, 6),
                "runtime_measured": runtime_measured,
                "runtime_measured_rate": round(runtime_measured / attempts, 6),
                "complete_executable": complete_executable,
                "complete_executable_rate": round(complete_executable / attempts, 6),
                "dependency_missing": dependency_missing,
                "dependency_missing_rate": round(dependency_missing / attempts, 6),
                "mean_sustainable_yield_score": round(mean(sustainable_yield_values), 6),
            })

    yield_path = ANALYSIS_DIR / "viability_yield_summary.csv"
    write_csv_rows(yield_path, yield_rows, [
        "group_type", "group_value", "route", "attempts",
        "generated", "generated_rate",
        "executable", "executable_rate",
        "runtime_measured", "runtime_measured_rate",
        "complete_executable", "complete_executable_rate",
        "dependency_missing", "dependency_missing_rate",
        "mean_sustainable_yield_score",
    ])
    print(f"Viability/yield summary → {yield_path}")

    # ── 2c. Fixed rule-frequency summary ───────────────────────────────────
    rule_ids = [
        "SENSOR_POKE_MODE",
        "DEEP_SEQUENTIAL_CHAIN",
        "HIGH_XCOM_INTENSITY",
        "HIGH_FREQUENCY_HEAVY_COMPUTE",
        "LARGE_FAN_OUT",
        "NO_DEPENDENCIES_DETECTED",
        "SPEC_CODE_EDGE_MISMATCH",
    ]
    rule_rows: list[dict[str, Any]] = []
    for group_type, key_fn in [("overall", lambda r: "all"), ("orchestrator", lambda r: r.get("target", "unknown"))]:
        grouped: dict[tuple[str, str], list[dict[str, str]]] = defaultdict(list)
        for row in rows:
            route = row.get("route_family", "")
            if route in ("direct", "mediated") and row.get("pisces_eco_rules_total") not in ("", None):
                grouped[(route, key_fn(row))].append(row)

        for (route, group_value), group_rows in sorted(grouped.items()):
            n = len(group_rows)
            for rule_id in rule_ids:
                count = sum(1 for r in group_rows if parse_bool(r.get(f"pisces_has_{rule_id}")))
                rule_rows.append({
                    "group_type": group_type,
                    "group_value": group_value,
                    "route": route,
                    "rule_id": rule_id,
                    "n": n,
                    "count": count,
                    "rate": round(count / n, 6) if n else None,
                })
    rule_path = ANALYSIS_DIR / "rule_frequency_summary.csv"
    write_csv_rows(rule_path, rule_rows, ["group_type", "group_value", "route", "rule_id", "n", "count", "rate"])
    print(f"Rule-frequency summary → {rule_path}")

    # ── 2d. Side-by-side conditional analyses ──────────────────────────────
    both_executable_results = paired_metric_results(
        pairs,
        metrics=METRICS,
        min_pairs=args.min_pairs,
        pair_filter=lambda p: parse_bool(p["direct"].get("eval_passed_executable"))
        and parse_bool(p["mediated"].get("eval_passed_executable")),
    )
    both_exec_path = ANALYSIS_DIR / "both_executable_comparison.csv"
    write_csv_rows(both_exec_path, both_executable_results, hyp_fields)
    print(f"Both-executable comparison → {both_exec_path}")

    both_complete_results = paired_metric_results(
        pairs,
        metrics=METRICS,
        min_pairs=args.min_pairs,
        pair_filter=lambda p: parse_bool(p["direct"].get("analysis_complete_executable"))
        and parse_bool(p["mediated"].get("analysis_complete_executable")),
    )
    both_complete_path = ANALYSIS_DIR / "both_complete_executable_comparison.csv"
    write_csv_rows(both_complete_path, both_complete_results, hyp_fields)
    print(f"Both-complete-executable comparison → {both_complete_path}")

    # ── 3. Per-subgroup effect sizes ─────────────────────────────────────────
    # By orchestrator
    for subgroup_col, subgroup_label in [
        ("target", "orchestrator"),
        ("pipeline_id", "pipeline"),
    ]:
        sub_effects: list[dict[str, Any]] = []
        for metric_id, metric_info in METRICS.items():
            field = metric_info["pisces_field"]
            # Group pairs by subgroup
            groups: dict[str, list[tuple[float, float]]] = defaultdict(list)
            for pair in pairs:
                dv = parse_float(pair["direct"].get(field))
                mv = parse_float(pair["mediated"].get(field))
                if dv is not None and mv is not None:
                    key = str(pair["direct"].get(subgroup_col, "unknown"))
                    groups[key].append((dv, mv))

            for key, vals in groups.items():
                if len(vals) < 3:
                    continue
                d_vals = [v[0] for v in vals]
                m_vals = [v[1] for v in vals]
                d_val = cohens_d(m_vals, d_vals)
                sub_effects.append({
                    "metric": metric_id,
                    "subgroup_type": subgroup_label,
                    "subgroup_value": key,
                    "n_pairs": len(vals),
                    "cohens_d": round(d_val, 4) if not math.isnan(d_val) else None,
                    "mean_difference": round(mean([m - d for d, m in vals]), 6),
                })

        if sub_effects:
            sub_path = ANALYSIS_DIR / f"effect_sizes_by_{subgroup_label}.csv"
            write_csv_rows(sub_path, sub_effects,
                           ["metric", "subgroup_type", "subgroup_value", "n_pairs", "cohens_d", "mean_difference"])
            print(f"Effect sizes by {subgroup_label} → {sub_path}")

    # ── 4. Mediation analysis (H5) ───────────────────────────────────────────
    # Does executability mediate the route → sustainability relationship?
    mediation_results: list[dict[str, Any]] = []

    # Mediator: passed_executable
    mediator_field = "eval_passed_executable"

    for metric_id, metric_info in METRICS.items():
        if metric_id == "gen_total_tokens":
            continue  # skip generation tokens for mediation

        field = metric_info["pisces_field"]

        # Build data: route (0=direct, 1=mediated), mediator, outcome
        med_data = []
        for pair in pairs:
            dv = parse_float(pair["direct"].get(field))
            mv = parse_float(pair["mediated"].get(field))
            d_med = pair["direct"].get(mediator_field, "").strip().lower()
            m_med = pair["mediated"].get(mediator_field, "").strip().lower()

            if dv is not None and mv is not None:
                med_data.append({
                    "route": 0,  # direct
                    "outcome": dv,
                    "mediator": 1.0 if d_med in ("true", "1", "yes") else 0.0,
                })
                med_data.append({
                    "route": 1,  # mediated
                    "outcome": mv,
                    "mediator": 1.0 if m_med in ("true", "1", "yes") else 0.0,
                })

        if not med_data:
            continue

        n_total = len(med_data)

        # Path c: total effect (route → outcome)
        route_vals = [d["route"] for d in med_data]
        outcome_vals = [d["outcome"] for d in med_data]
        c_coef, c_p = _simple_linear_regression(route_vals, outcome_vals)

        # Path a: route → mediator
        mediator_vals = [d["mediator"] for d in med_data]
        a_coef, a_p = _simple_linear_regression(route_vals, mediator_vals)

        # Path b + c': mediator + route → outcome (multiple regression)
        b_coef, cp_coef, b_p, cp_p = _mediation_regression(
            route_vals, mediator_vals, outcome_vals
        )

        # Indirect effect = a * b
        indirect = a_coef * b_coef
        # Proportion mediated
        if abs(c_coef) > 1e-10:
            prop_mediated = indirect / c_coef
        else:
            prop_mediated = float("nan")

        mediation_results.append({
            "metric": metric_id,
            "label": metric_info["label"],
            "n_observations": n_total,
            "path_c_total_effect": round(c_coef, 6),
            "path_c_p_value": round(c_p, 6),
            "path_a_route_to_mediator": round(a_coef, 6),
            "path_a_p_value": round(a_p, 6),
            "path_b_mediator_to_outcome": round(b_coef, 6),
            "path_b_p_value": round(b_p, 6),
            "path_cp_direct_effect": round(cp_coef, 6),
            "path_cp_p_value": round(cp_p, 6),
            "indirect_effect": round(indirect, 6),
            "proportion_mediated": round(prop_mediated, 4) if not math.isnan(prop_mediated) else None,
        })

    if mediation_results:
        med_path = ANALYSIS_DIR / "mediation_results.csv"
        write_csv_rows(med_path, mediation_results, [
            "metric", "label", "n_observations",
            "path_c_total_effect", "path_c_p_value",
            "path_a_route_to_mediator", "path_a_p_value",
            "path_b_mediator_to_outcome", "path_b_p_value",
            "path_cp_direct_effect", "path_cp_p_value",
            "indirect_effect", "proportion_mediated",
        ])
        print(f"Mediation analysis → {med_path}")

    # ── 5. Trade-off analysis (H6) ──────────────────────────────────────────
    tradeoff_rows: list[dict[str, Any]] = []
    for pair in pairs:
        # Generation tokens
        dt = parse_float(pair["direct"].get("gen_total_tokens"))
        mt = parse_float(pair["mediated"].get("gen_total_tokens"))
        if dt is None or mt is None or dt == 0:
            continue

        # Runtime emissions
        de = parse_float(pair["direct"].get("pisces_runtime_emissions_kgco2eq"))
        me = parse_float(pair["mediated"].get("pisces_runtime_emissions_kgco2eq"))

        token_delta = mt - dt  # extra tokens for mediated generation

        # Approximate carbon cost of generation tokens
        # ~0.3 g CO2 per 1k tokens for typical LLM inference (ballpark estimate)
        CARBON_PER_1K_TOKENS_KG = 0.0003 / 1000  # kg CO2 per token
        gen_carbon_delta = token_delta * CARBON_PER_1K_TOKENS_KG

        if de is not None and me is not None:
            runtime_delta_per_run = me - de  # negative = mediated saves carbon
            if abs(runtime_delta_per_run) > 1e-15:
                breakeven = gen_carbon_delta / abs(runtime_delta_per_run)
            else:
                breakeven = float("inf")
        else:
            runtime_delta_per_run = None
            breakeven = None

        tradeoff_rows.append({
            "match_key": pair["match_key"],
            "model_id": pair["model_id"],
            "pipeline_id": pair["pipeline_id"],
            "target": pair["target"],
            "gen_tokens_direct": dt,
            "gen_tokens_mediated": mt,
            "gen_token_delta": token_delta,
            "gen_carbon_delta_kgco2eq": round(gen_carbon_delta, 10),
            "runtime_emissions_direct": de,
            "runtime_emissions_mediated": me,
            "runtime_emissions_delta": round(runtime_delta_per_run, 10) if runtime_delta_per_run is not None else None,
            "break_even_runs": round(breakeven, 1) if breakeven is not None else None,
            "pays_off": breakeven is not None and breakeven < 365 if breakeven is not None else None,
        })

    breakevens = []
    pays_off_count = 0
    if tradeoff_rows:
        tradeoff_path = ANALYSIS_DIR / "tradeoff_analysis.csv"
        write_csv_rows(tradeoff_path, tradeoff_rows, [
            "match_key", "model_id", "pipeline_id", "target",
            "gen_tokens_direct", "gen_tokens_mediated", "gen_token_delta",
            "gen_carbon_delta_kgco2eq",
            "runtime_emissions_direct", "runtime_emissions_mediated",
            "runtime_emissions_delta",
            "break_even_runs", "pays_off",
        ])
        print(f"Trade-off analysis → {tradeoff_path}")

        # Summary stats
        pays_off_count = sum(1 for r in tradeoff_rows if r.get("pays_off"))
        breakevens = [r["break_even_runs"] for r in tradeoff_rows
                      if r["break_even_runs"] is not None and r["break_even_runs"] != float("inf")
                      and r["break_even_runs"] > 0]
        print(f"  Trade-off: {pays_off_count}/{len(tradeoff_rows)} pairs pay off within 365 runs")
        if breakevens:
            print(f"  Median break-even: {sorted(breakevens)[len(breakevens)//2]:.0f} runs")

    # ── 6. Write analysis report ─────────────────────────────────────────────
    report_lines = [
        "# Sustainability Experiment: Analysis Report",
        "",
        f"**Date**: Generated by 04_statistical_analysis.py",
        f"**Dataset**: {dataset_path}",
        f"**Matched pairs**: {len(pairs)}",
        "",
        "## Hypothesis Tests",
        "",
        "| Metric | n | Direct Mean | Mediated Mean | Δ | Cohen's d | p-value | Significant? | Supported? |",
        "|--------|---|-------------|---------------|---|-----------|---------|-------------|-----------|",
    ]

    for hr in hyp_results:
        sig_mark = "✓" if hr["t_significant_05"] else ""
        sup_mark = "✓" if hr["hypothesis_supported"] else ""
        report_lines.append(
            f"| {hr['label']} | {hr['n_pairs']} | {hr['mean_direct']:.4f} | {hr['mean_mediated']:.4f} | "
            f"{hr['mean_difference']:.4f} | {hr['cohens_d']} | {hr['t_p_value']:.4f} | {sig_mark} | {sup_mark} |"
        )

    report_lines += [
        "",
        "## Mediation Analysis (via executability)",
        "",
        "| Metric | Total Effect | Direct Effect | Indirect Effect | % Mediated |",
        "|--------|-------------|---------------|-----------------|------------|",
    ]
    for mr in mediation_results:
        report_lines.append(
            f"| {mr['label']} | {mr['path_c_total_effect']:.4f} | {mr['path_cp_direct_effect']:.4f} | "
            f"{mr['indirect_effect']:.4f} | {mr['proportion_mediated']} |"
        )

    overall_yield = {
        r["route"]: r
        for r in yield_rows
        if r["group_type"] == "overall" and r["group_value"] == "all"
    }
    if overall_yield:
        report_lines += [
            "",
            "## Production Viability / Sustainable Yield",
            "",
            "| Route | Attempts | Executable Rate | Complete Executable Rate | Dependency-Missing Rate | Mean Sustainable Yield Score |",
            "|-------|----------|-----------------|--------------------------|-------------------------|------------------------------|",
        ]
        for route in ("direct", "mediated"):
            row = overall_yield.get(route)
            if not row:
                continue
            report_lines.append(
                f"| {route} | {row['attempts']} | {row['executable_rate']:.3f} | "
                f"{row['complete_executable_rate']:.3f} | {row['dependency_missing_rate']:.3f} | "
                f"{row['mean_sustainable_yield_score']:.3f} |"
            )

    report_lines += [
        "",
        "## Conditional Side-by-Side Comparisons",
        "",
        f"- Pairs where both routes are executable: {sum(1 for p in pairs if parse_bool(p['direct'].get('eval_passed_executable')) and parse_bool(p['mediated'].get('eval_passed_executable')))}",
        f"- Pairs where both routes are complete and executable: {sum(1 for p in pairs if parse_bool(p['direct'].get('analysis_complete_executable')) and parse_bool(p['mediated'].get('analysis_complete_executable')))}",
        f"- Wrote both-executable comparison table: `{both_exec_path.name}`",
        f"- Wrote both-complete-executable comparison table: `{both_complete_path.name}`",
    ]

    report_lines += [
        "",
        "## Trade-off Analysis",
        "",
    ]
    if tradeoff_rows:
        report_lines.append(f"- Pairs with trade-off data: {len(tradeoff_rows)}")
        report_lines.append(f"- Pairs where mediated generation pays off within 365 runs: {pays_off_count}/{len(tradeoff_rows)}")
    else:
        report_lines.append("- No trade-off data available (missing token counts or runtime emissions)")
    if breakevens:
        report_lines.append(f"- Median break-even runs: {sorted(breakevens)[len(breakevens)//2]:.0f}")

    report_path = ANALYSIS_DIR / "analysis_report.md"
    report_path.write_text("\n".join(report_lines), encoding="utf-8")
    print(f"Analysis report → {report_path}")

    print("\n✓ Analysis complete. All outputs in:", ANALYSIS_DIR)


# ── Simple regression helpers ────────────────────────────────────────────────


def _simple_linear_regression(x: list[float], y: list[float]) -> tuple[float, float]:
    """Returns (beta, p_value) for y ~ x."""
    n = len(x)
    if n < 3:
        return 0.0, 1.0
    mx = mean(x)
    my = mean(y)
    num = sum((xi - mx) * (yi - my) for xi, yi in zip(x, y))
    den = sum((xi - mx) ** 2 for xi in x)
    if abs(den) < 1e-15:
        return 0.0, 1.0
    beta = num / den
    # Standard error and t-test
    residuals = [yi - (my + beta * (xi - mx)) for xi, yi in zip(x, y)]
    rss = sum(r**2 for r in residuals)
    se = math.sqrt(rss / (n - 2) / den) if n > 2 and den > 1e-15 else float("inf")
    t_stat = beta / se if se > 1e-15 else 0.0
    p_value = _t_sf(abs(t_stat), n - 2) * 2
    return beta, p_value


def _mediation_regression(
    x: list[float], m: list[float], y: list[float]
) -> tuple[float, float, float, float]:
    """
    Multiple regression y ~ x + m.
    Returns (b_m (mediator coef), b_x (route coef), p_m, p_x).
    """
    n = len(x)
    if n < 4:
        return 0.0, 0.0, 1.0, 1.0

    # Center variables
    mx = mean(x)
    mm = mean(m)
    my_val = mean(y)

    cx = [xi - mx for xi in x]
    cm = [mi - mm for mi in m]
    cy = [yi - my_val for yi in y]

    # Compute using normal equations
    sxx = sum(xi**2 for xi in cx)
    sxm = sum(xi * mi for xi, mi in zip(cx, cm))
    smm = sum(mi**2 for mi in cm)
    sxy = sum(xi * yi for xi, yi in zip(cx, cy))
    smy = sum(mi * yi for mi, yi in zip(cm, cy))

    # Solve:
    # [sxx  sxm] [b_x] = [sxy]
    # [sxm  smm] [b_m]   [smy]
    det = sxx * smm - sxm * sxm
    if abs(det) < 1e-15:
        return 0.0, 0.0, 1.0, 1.0

    b_x = (sxy * smm - smy * sxm) / det
    b_m = (smy * sxx - sxy * sxm) / det

    # Standard errors
    residuals = [cyi - b_x * cxi - b_m * cmi for cxi, cmi, cyi in zip(cx, cm, cy)]
    rss = sum(r**2 for r in residuals)
    dof = n - 3

    if dof <= 0 or det <= 1e-15:
        return b_m, b_x, 1.0, 1.0

    sigma2 = rss / dof
    var_b_m = sigma2 * sxx / det if det > 1e-15 else float("inf")
    var_b_x = sigma2 * smm / det if det > 1e-15 else float("inf")

    se_m = math.sqrt(abs(var_b_m))
    se_x = math.sqrt(abs(var_b_x))

    t_m = b_m / se_m if se_m > 1e-15 else 0.0
    t_x = b_x / se_x if se_x > 1e-15 else 0.0

    p_m = _t_sf(abs(t_m), dof) * 2
    p_x = _t_sf(abs(t_x), dof) * 2

    return b_m, b_x, p_m, p_x


if __name__ == "__main__":
    main()
