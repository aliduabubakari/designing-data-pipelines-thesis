#!/usr/bin/env python3
"""
05_plot_results.py — Generate publication-quality figures for the
sustainability experiment.

Produces:
1. Forest plot of per-metric effect sizes (Cohen's d)
2. Violin/box plot of eco-design violations by route
3. Scatter: sustainability index vs. code quality, colored by route
4. Bar chart: eco-design rule frequency by route × orchestrator
5. Break-even plot: runs to amortize generation cost
6. Mediation path diagram values

Requires: matplotlib (optional — graceful fallback if unavailable)

Usage:
    python scripts/05_plot_results.py [--dataset results/screening01/full_dataset.csv]
"""
from __future__ import annotations

import argparse
import sys
from pathlib import Path
from typing import Any

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "scripts"))

from _common import ANALYSIS_DIR, RESULTS_ROOT, read_csv_rows

try:
    import matplotlib
    matplotlib.use("Agg")  # non-interactive backend
    import matplotlib.pyplot as plt
    import matplotlib.ticker as mticker
    HAS_MPL = True
except ImportError:
    HAS_MPL = False
    print("matplotlib not available — install with: pip install matplotlib")


METRIC_LABELS = {
    "executable_score": "Executable\nYield",
    "runtime_measured_score": "PISCES Runtime\nCoverage",
    "graph_completeness_score": "Dependency\nCompleteness",
    "eco_rules_total": "Total Eco-Design\nViolations",
    "eco_rules_major": "Major Eco-Design\nViolations",
    "sustainability_index": "Raw Static\nSustainability",
    "dependency_adjusted_sustainability": "Dependency-Adjusted\nSustainability",
    "executable_adjusted_sustainability": "Executable-Adjusted\nSustainability",
    "orcheval_adjusted_sustainability": "Orcheval-Adjusted\nSustainability",
    "static_compliance_adjusted_sustainability": "Static+Compliance\nAdjusted",
    "sustainable_yield_score": "Sustainable\nYield",
    "import_emissions_kgco2eq": "Import Carbon\n(kgCO₂eq)",
    "runtime_energy_kwh": "Runtime Energy\n(kWh)",
    "runtime_emissions_kgco2eq": "Runtime Carbon\n(kgCO₂eq)",
    "gen_total_tokens": "Generation\nTokens",
}

DIRECTION_LABELS = {
    "lower_better": "← favours OPOS",
    "higher_better": "favours OPOS →",
}


def parse_float(val: Any) -> float | None:
    if val is None or str(val).strip() == "" or str(val).strip().lower() in ("none", "null", "nan"):
        return None
    try:
        return float(val)
    except (ValueError, TypeError):
        return None


def main() -> None:
    if not HAS_MPL:
        print("Skipping plots: matplotlib not available.")
        return

    parser = argparse.ArgumentParser(description="Generate sustainability experiment plots.")
    parser.add_argument("--dataset", type=str, default=None)
    parser.add_argument("--hypothesis-file", type=str, default=None)
    parser.add_argument("--dpi", type=int, default=150)
    args = parser.parse_args()

    dataset_path = Path(args.dataset) if args.dataset else (RESULTS_ROOT / "full_dataset.csv")
    hyp_path = Path(args.hypothesis_file) if args.hypothesis_file else (ANALYSIS_DIR / "hypothesis_tests.csv")

    if not dataset_path.exists():
        print(f"Dataset not found: {dataset_path}")
        return

    rows = read_csv_rows(dataset_path)
    print(f"Loaded {len(rows)} rows")

    ensure_dir = ANALYSIS_DIR.mkdir(parents=True, exist_ok=True)

    # ── Plot 1: Forest plot of effect sizes ──────────────────────────────────
    if hyp_path.exists():
        hyp_rows = read_csv_rows(hyp_path)
        fig, ax = plt.subplots(figsize=(10, len(hyp_rows) * 0.45 + 1.5))

        metrics = []
        d_vals = []
        labels = []
        for hr in hyp_rows:
            d_str = hr.get("cohens_d", "")
            label = hr.get("label", hr.get("metric", ""))
            try:
                d = float(d_str) if d_str else None
            except (ValueError, TypeError):
                d = None
            if d is not None and not (d != d):  # NaN check
                metrics.append(hr["metric"])
                d_vals.append(d)
                direction = hr.get("direction", "lower_better")
                labels.append(f"{METRIC_LABELS.get(hr['metric'], label)}\n{DIRECTION_LABELS.get(direction, '')}")

        if d_vals:
            colors = ["#2ecc71" if d < 0 else "#e74c3c" for d in d_vals]
            y_pos = range(len(d_vals))
            ax.barh(y_pos, d_vals, color=colors, alpha=0.8, edgecolor="white")
            ax.axvline(x=0, color="black", linewidth=0.8, linestyle="--")
            ax.set_yticks(y_pos)
            ax.set_yticklabels(labels, fontsize=9)
            ax.set_xlabel("Cohen's d (mediated − direct)", fontsize=11)
            ax.set_title("Effect of OPOS-Mediated Generation on Sustainability Metrics", fontsize=13, fontweight="bold")

            # Add effect size reference lines
            for ref, ls, lbl in [(-0.8, ":", "large"), (-0.5, "--", "medium"), (-0.2, "-.", "small"),
                                   (0.2, "-.", "small"), (0.5, "--", "medium"), (0.8, ":", "large")]:
                ax.axvline(x=ref, color="gray", linewidth=0.5, linestyle=ls, alpha=0.4)

            ax.invert_yaxis()
            plt.tight_layout()
            fig.savefig(ANALYSIS_DIR / "forest_plot_effect_sizes.png", dpi=args.dpi, bbox_inches="tight")
            plt.close(fig)
            print(f"Forest plot → {ANALYSIS_DIR / 'forest_plot_effect_sizes.png'}")

        # Plot 1b: raw vs validity-adjusted sustainability means
        adjustment_metrics = [
            "sustainability_index",
            "executable_adjusted_sustainability",
            "orcheval_adjusted_sustainability",
            "static_compliance_adjusted_sustainability",
        ]
        adj_rows = [r for r in hyp_rows if r.get("metric") in adjustment_metrics]
        if adj_rows:
            fig, ax = plt.subplots(figsize=(11, 5.5))
            labels = [METRIC_LABELS.get(r["metric"], r["label"]).replace("\n", " ") for r in adj_rows]
            direct_means = [parse_float(r.get("mean_direct")) or 0.0 for r in adj_rows]
            mediated_means = [parse_float(r.get("mean_mediated")) or 0.0 for r in adj_rows]
            x = list(range(len(adj_rows)))
            width = 0.36

            ax.bar([xi - width / 2 for xi in x], direct_means, width, label="Direct",
                   color="#e74c3c", alpha=0.82)
            ax.bar([xi + width / 2 for xi in x], mediated_means, width, label="OPOS-Mediated",
                   color="#2ecc71", alpha=0.82)
            ax.set_xticks(x)
            ax.set_xticklabels(labels, rotation=20, ha="right")
            ax.set_ylabel("Mean score", fontsize=11)
            ax.set_title("Raw vs Validity-Adjusted Sustainability", fontsize=13, fontweight="bold")
            ax.legend()
            ax.set_ylim(bottom=0)
            ax.grid(axis="y", alpha=0.2)
            plt.tight_layout()
            fig.savefig(ANALYSIS_DIR / "sustainability_adjustment_comparison.png", dpi=args.dpi, bbox_inches="tight")
            plt.close(fig)
            print(f"Adjustment comparison → {ANALYSIS_DIR / 'sustainability_adjustment_comparison.png'}")

    # ── Plot 2: Eco-design violations by route ───────────────────────────────
    direct_eco = []
    mediated_eco = []
    for row in rows:
        val = parse_float(row.get("pisces_eco_rules_total"))
        if val is not None:
            if row.get("route_family") == "direct":
                direct_eco.append(val)
            elif row.get("route_family") == "mediated":
                mediated_eco.append(val)

    if direct_eco or mediated_eco:
        fig, ax = plt.subplots(figsize=(8, 5))
        data = [direct_eco, mediated_eco]
        bp = ax.boxplot(data, labels=["Direct", "OPOS-Mediated"], patch_artist=True, widths=0.5)
        bp["boxes"][0].set_facecolor("#e74c3c")
        bp["boxes"][1].set_facecolor("#2ecc71")
        for box in bp["boxes"]:
            box.set_alpha(0.7)

        # Add individual points with jitter
        import random as _random
        for i, d in enumerate(data):
            if d:
                jitter = [(i + 1) + _random.gauss(0, 0.04) for _ in d]
                ax.scatter(jitter, d, alpha=0.4, s=20, color="black")

        ax.set_ylabel("Eco-Design Violations", fontsize=11)
        ax.set_title("Eco-Design Violations by Generation Route", fontsize=13, fontweight="bold")

        # Add mean labels
        for i, d in enumerate(data):
            if d:
                m = sum(d) / len(d)
                ax.annotate(f"μ={m:.1f}", xy=(i + 1, m), xytext=(i + 1.35, m),
                            fontsize=9, va="center")

        plt.tight_layout()
        fig.savefig(ANALYSIS_DIR / "eco_violations_by_route.png", dpi=args.dpi, bbox_inches="tight")
        plt.close(fig)
        print(f"Eco violations plot → {ANALYSIS_DIR / 'eco_violations_by_route.png'}")

    # ── Plot 3: Sustainability vs Code Quality ───────────────────────────────
    sus_vals = {"direct": [], "mediated": []}
    qual_vals = {"direct": [], "mediated": []}
    for row in rows:
        sus = parse_float(row.get("pisces_sustainability_index"))
        qual = parse_float(row.get("eval_static_score"))
        route = row.get("route_family", "")
        if sus is not None and qual is not None and route in sus_vals:
            sus_vals[route].append(sus)
            qual_vals[route].append(qual)

    if sus_vals["direct"] or sus_vals["mediated"]:
        fig, ax = plt.subplots(figsize=(8, 6))
        for route, color, marker in [("direct", "#e74c3c", "o"), ("mediated", "#2ecc71", "^")]:
            if sus_vals[route]:
                ax.scatter(qual_vals[route], sus_vals[route], c=color, label=route.capitalize(),
                           alpha=0.6, edgecolors="white", s=50, marker=marker)

        ax.set_xlabel("Static Code Quality Score (orcheval)", fontsize=11)
        ax.set_ylabel("Sustainability Index (PISCES)", fontsize=11)
        ax.set_title("Sustainability vs. Code Quality", fontsize=13, fontweight="bold")
        ax.legend()
        plt.tight_layout()
        fig.savefig(ANALYSIS_DIR / "sustainability_vs_quality.png", dpi=args.dpi, bbox_inches="tight")
        plt.close(fig)
        print(f"Sustainability vs quality → {ANALYSIS_DIR / 'sustainability_vs_quality.png'}")

    # ── Plot 4: Eco-rules by route × orchestrator ────────────────────────────
    orch_data: dict[str, dict[str, list[float]]] = {}
    for row in rows:
        val = parse_float(row.get("pisces_eco_rules_total"))
        target = row.get("target", "unknown")
        route = row.get("route_family", "")
        if val is not None:
            orch_data.setdefault(target, {}).setdefault(route, []).append(val)

    if orch_data:
        fig, ax = plt.subplots(figsize=(10, 5))
        orchestrators = sorted(orch_data.keys())
        x = range(len(orchestrators))
        width = 0.35

        direct_means = []
        mediated_means = []
        for orch in orchestrators:
            d_vals = orch_data[orch].get("direct", [])
            m_vals = orch_data[orch].get("mediated", [])
            direct_means.append(sum(d_vals) / len(d_vals) if d_vals else 0)
            mediated_means.append(sum(m_vals) / len(m_vals) if m_vals else 0)

        ax.bar([xi - width/2 for xi in x], direct_means, width, label="Direct", color="#e74c3c", alpha=0.8)
        ax.bar([xi + width/2 for xi in x], mediated_means, width, label="OPOS-Mediated", color="#2ecc71", alpha=0.8)
        ax.set_xticks(x)
        ax.set_xticklabels([o.capitalize() for o in orchestrators])
        ax.set_ylabel("Mean Eco-Design Violations", fontsize=11)
        ax.set_title("Eco-Design Violations by Route and Orchestrator", fontsize=13, fontweight="bold")
        ax.legend()
        plt.tight_layout()
        fig.savefig(ANALYSIS_DIR / "eco_violations_by_route_orchestrator.png", dpi=args.dpi, bbox_inches="tight")
        plt.close(fig)
        print(f"Eco by orchestrator → {ANALYSIS_DIR / 'eco_violations_by_route_orchestrator.png'}")

    # ── Plot 5: Break-even analysis ──────────────────────────────────────────
    tradeoff_path = ANALYSIS_DIR / "tradeoff_analysis.csv"
    if tradeoff_path.exists():
        to_rows = read_csv_rows(tradeoff_path)
        be_values = []
        labels = []
        for r in to_rows:
            be = parse_float(r.get("break_even_runs"))
            if be is not None and be > 0 and be != float("inf"):
                be_values.append(be)
                labels.append(f"{r.get('model_id','')[:20]}")

        if be_values:
            fig, ax = plt.subplots(figsize=(12, max(6, len(be_values) * 0.3)))
            sorted_idx = sorted(range(len(be_values)), key=lambda i: be_values[i])
            sorted_be = [be_values[i] for i in sorted_idx]
            sorted_labels = [labels[i] for i in sorted_idx]
            colors = ["#2ecc71" if be <= 365 else "#e74c3c" for be in sorted_be]

            ax.barh(range(len(sorted_be)), sorted_be, color=colors, alpha=0.8)
            ax.axvline(x=365, color="blue", linestyle="--", linewidth=1, alpha=0.7, label="1 year (365 runs)")
            ax.set_yticks(range(len(sorted_be)))
            ax.set_yticklabels(sorted_labels, fontsize=8)
            ax.set_xlabel("Break-Even Runs", fontsize=11)
            ax.set_title("Runs Needed to Amortize OPOS Generation Carbon Cost", fontsize=13, fontweight="bold")
            ax.legend()
            plt.tight_layout()
            fig.savefig(ANALYSIS_DIR / "breakeven_analysis.png", dpi=args.dpi, bbox_inches="tight")
            plt.close(fig)
            print(f"Break-even plot → {ANALYSIS_DIR / 'breakeven_analysis.png'}")

    print("\n✓ All plots generated in:", ANALYSIS_DIR)


if __name__ == "__main__":
    main()
