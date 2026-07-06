#!/usr/bin/env python3
"""
Generate LaTeX-formatted tables and detailed statistics for the
sustainability experiment chapter.

Output: results/screening01/analysis/latex_tables.tex (includable snippets)
"""
from __future__ import annotations

import csv
import sys
from collections import defaultdict
from math import sqrt
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "scripts"))
from _common import ANALYSIS_DIR, RESULTS_ROOT, read_csv_rows


def p(val):
    try:
        return float(val) if val and str(val).strip().lower() not in ("none", "null", "nan", "") else None
    except (ValueError, TypeError):
        return None


def msd(values, fmt=".2f"):
    """Return 'mean±sd' string."""
    if not values:
        return "N/A"
    m = sum(values) / len(values)
    if len(values) < 2:
        return f"{m:{fmt}}"
    sd = sqrt(sum((x - m) ** 2 for x in values) / (len(values) - 1))
    return f"{m:{fmt}}$\\pm${sd:{fmt}}"


def bold_if(value_str, condition):
    """Wrap in \\textbf{} if condition is true."""
    if condition:
        return f"\\textbf{{{value_str}}}"
    return value_str


# ── Load data ────────────────────────────────────────────────────────────────
rows = read_csv_rows(RESULTS_ROOT / "full_dataset.csv")
print(f"Loaded {len(rows)} rows")

# Build matched pairs
by_key: dict[str, dict[str, dict[str, str]]] = defaultdict(dict)
for r in rows:
    route = r.get("route_family", "")
    if route not in ("direct", "mediated"):
        continue
    key = "|".join([
        r.get("model_id", ""),
        r.get("pipeline_id", ""),
        r.get("target", ""),
        r.get("replicate", "1"),
    ])
    by_key[key][route] = r

pairs = []
for key, routes in by_key.items():
    if "direct" in routes and "mediated" in routes:
        pairs.append(routes)

def get_eco(r): return p(r.get("pisces_eco_rules_total"))
def get_sus(r): return p(r.get("pisces_sustainability_index"))
def get_imp(r): return p(r.get("pisces_import_emissions_kgco2eq"))
def get_rte(r): return p(r.get("pisces_runtime_energy_kwh"))
def get_exe(r): return r.get("eval_passed_executable", "").lower() in ("true", "1", "yes")
def get_static(r): return p(r.get("eval_static_score"))
def get_compl(r): return p(r.get("eval_compliance_score"))

# ── Helper: group pairs by a key function ───────────────────────────────────
def group_pairs(pairs, key_fn):
    groups: dict[str, list[dict[str, dict[str, str]]]] = defaultdict(list)
    for pair in pairs:
        groups[key_fn(pair)].append(pair)
    return dict(groups)


# ══════════════════════════════════════════════════════════════════════════════
# TABLE 1: Overall matched-pairs comparison
# ══════════════════════════════════════════════════════════════════════════════

def build_overall_table():
    metrics = [
        ("Eco-Design Violations", get_eco, "lower"),
        ("Sustainability Index", get_sus, "higher"),
        ("Import CO$_2$ (kg)", get_imp, "lower"),
        ("Runtime Energy (kWh)", get_rte, "lower"),
        ("Static Score (orcheval)", get_static, "higher"),
        ("Compliance Score (orcheval)", get_compl, "higher"),
        ("Executability Rate", get_exe, "higher"),
    ]

    lines = []
    lines.append(r"\begin{table}[htbp]")
    lines.append(r"\centering")
    lines.append(r"\caption{Overall sustainability comparison between direct and OPOS-mediated generation. "
                 r"Values are mean $\pm$ standard deviation across $n$ matched pairs. "
                 r"Cohen's $d$ computed for paired differences (mediated $-$ direct). "
                 r"Bold indicates the better-performing route per metric.}")
    lines.append(r"\label{tab:overall-comparison}")
    lines.append(r"\small")
    lines.append(r"\begin{tabular}{l r c c c c c}")
    lines.append(r"\toprule")
    lines.append(r"Metric & $n$ & Direct & Mediated & $\Delta$ & Cohen's $d$ & $p$-value \\")
    lines.append(r"\midrule")

    for label, fn, direction in metrics:
        d_vals = []
        m_vals = []
        diffs = []
        for pair in pairs:
            dv = fn(pair["direct"])
            mv = fn(pair["mediated"])
            if dv is not None and mv is not None:
                d_vals.append(dv)
                m_vals.append(mv)
                diffs.append(mv - dv)

        if len(diffs) < 3:
            continue

        n = len(diffs)
        d_mean = sum(d_vals) / n
        m_mean = sum(m_vals) / n
        delta = sum(diffs) / n

        d_sd = sqrt(sum((x - d_mean) ** 2 for x in d_vals) / (n - 1)) if n > 1 else 0
        m_sd = sqrt(sum((x - m_mean) ** 2 for x in m_vals) / (n - 1)) if n > 1 else 0
        diff_sd = sqrt(sum((x - delta) ** 2 for x in diffs) / (n - 1)) if n > 1 else 1

        cohens_d_val = delta / diff_sd if diff_sd > 0 else 0

        # Paired t-test
        if diff_sd > 0 and n > 1:
            se = diff_sd / sqrt(n)
            t_stat = delta / se
            # Approximate p-value via normal
            import math
            p_val = 2 * (1 - 0.5 * (1 + math.erf(abs(t_stat) / sqrt(2))))
        else:
            p_val = 1.0

        # Determine which is better
        if direction == "lower":
            direct_better = d_mean < m_mean
        else:
            direct_better = d_mean > m_mean

        d_str = bold_if(f"{d_mean:.3f}$\\pm${d_sd:.3f}", direct_better and not (direction == "lower" and d_mean < m_mean))
        m_str = bold_if(f"{m_mean:.3f}$\\pm${m_sd:.3f}", not direct_better)

        # For executability rate, treat as percentage
        if label == "Executability Rate":
            d_str = bold_if(f"{d_mean*100:.1f}\\%", d_mean > m_mean)
            m_str = bold_if(f"{m_mean*100:.1f}\\%", m_mean < d_mean)
            delta_str = f"{delta*100:+.1f}pp"
        else:
            delta_str = f"{delta:+.3f}"

        d_label = f"{cohens_d_val:+.2f}"
        p_label = f"{p_val:.4f}" if p_val >= 0.0001 else "$<$0.0001"
        if p_val < 0.05:
            p_label = f"\\textbf{{{p_label}}}"

        lines.append(f"{label} & {n} & {d_str} & {m_str} & {delta_str} & {d_label} & {p_label} \\\\")

    lines.append(r"\bottomrule")
    lines.append(r"\end{tabular}")
    lines.append(r"\end{table}")
    return "\n".join(lines)


# ══════════════════════════════════════════════════════════════════════════════
# TABLE 2: Per-Orchestrator Breakdown
# ══════════════════════════════════════════════════════════════════════════════

def build_orchestrator_table():
    metrics = [
        ("Eco Violations", get_eco, "lower"),
        ("Sust. Index", get_sus, "higher"),
        ("Import CO$_2$ (kg)", get_imp, "lower"),
        ("Runtime kWh", get_rte, "lower"),
        ("Executability", get_exe, "higher"),
    ]

    targets_order = ["airflow", "prefect", "dagster"]

    lines = []
    lines.append(r"\begin{table}[htbp]")
    lines.append(r"\centering")
    lines.append(r"\caption{Sustainability metrics by orchestrator target and generation route. "
                 r"Values are mean $\pm$ standard deviation. Cohen's $d$ and $p$-value from paired tests "
                 r"within each orchestrator subgroup. Bold indicates the better route per metric.}")
    lines.append(r"\label{tab:orchestrator-comparison}")
    lines.append(r"\small")
    lines.append(r"\begin{tabular}{l l r c c c c}")
    lines.append(r"\toprule")
    lines.append(r"Target & Metric & $n$ & Direct & Mediated & Cohen's $d$ & $p$ \\")
    lines.append(r"\midrule")

    first_target = True
    for target in targets_order:
        target_pairs = [p for p in pairs if p["direct"].get("target", "") == target]
        if not target_pairs:
            continue

        for metric_i, (label, fn, direction) in enumerate(metrics):
            d_vals, m_vals, diffs = [], [], []
            for pair in target_pairs:
                dv = fn(pair["direct"]); mv = fn(pair["mediated"])
                if dv is not None and mv is not None:
                    d_vals.append(dv); m_vals.append(mv); diffs.append(mv - dv)

            if len(diffs) < 3:
                continue

            n = len(diffs)
            d_mean = sum(d_vals) / n; m_mean = sum(m_vals) / n
            delta = sum(diffs) / n
            d_sd = sqrt(sum((x - d_mean)**2 for x in d_vals) / (n-1)) if n > 1 else 0
            m_sd = sqrt(sum((x - m_mean)**2 for x in m_vals) / (n-1)) if n > 1 else 0
            diff_sd = sqrt(sum((x - delta)**2 for x in diffs) / (n-1)) if n > 1 else 1
            d_val = delta / diff_sd if diff_sd > 0 else 0

            import math
            se = diff_sd / sqrt(n) if diff_sd > 0 else 1
            t_stat = delta / se if se > 0 else 0
            p_val = 2 * (1 - 0.5 * (1 + math.erf(abs(t_stat) / sqrt(2))))

            if direction == "lower":
                direct_better = d_mean < m_mean
            else:
                direct_better = d_mean > m_mean

            # Format values
            if label == "Executability":
                d_str = f"{d_mean*100:.0f}\\%"; m_str = f"{m_mean*100:.0f}\\%"
            elif label in ("Import CO$_2$ (kg)", "Runtime kWh"):
                d_str = f"{d_mean:.1e}"; m_str = f"{m_mean:.1e}"
            else:
                d_str = f"{d_mean:.2f}$\\pm${d_sd:.2f}"
                m_str = f"{m_mean:.2f}$\\pm${m_sd:.2f}"

            d_str = bold_if(d_str, direct_better)
            m_str = bold_if(m_str, not direct_better)
            d_label = f"{d_val:+.2f}"
            p_label = f"{p_val:.4f}" if p_val >= 0.0001 else "$<$0.0001"
            if p_val < 0.05:
                p_label = f"\\textbf{{{p_label}}}"

            target_cell = f"\\makecell{{ {target.capitalize()} }}" if metric_i == 0 else ""
            lines.append(f"{target_cell} & {label} & {n} & {d_str} & {m_str} & {d_label} & {p_label} \\\\")
        if first_target:
            lines.append(r"\midrule")
            first_target = False

    lines.append(r"\bottomrule")
    lines.append(r"\end{tabular}")
    lines.append(r"\end{table}")
    return "\n".join(lines)


# ══════════════════════════════════════════════════════════════════════════════
# TABLE 3: Per-Model Summary
# ══════════════════════════════════════════════════════════════════════════════

def build_model_table():
    groups = group_pairs(pairs, lambda p: p["direct"].get("model_id", "").split("/")[-1][:35])

    lines = []
    lines.append(r"\begin{table}[htbp]")
    lines.append(r"\centering")
    lines.append(r"\caption{Per-model sustainability comparison. "
                 r"Values are mean $\pm$ standard deviation across pipeline--orchestrator pairs. "
                 r"Bold indicates the better-performing route. "
                 r"Models are sorted by the number of matched pairs.}")
    lines.append(r"\label{tab:model-comparison}")
    lines.append(r"\small")
    lines.append(r"\begin{tabular}{l r c c c c}")
    lines.append(r"\toprule")
    lines.append(r"Model & $n$ & Eco Viol. (D) & Eco Viol. (M) & Sust. Idx (D) & Sust. Idx (M) & Exec (D) & Exec (M) \\")
    lines.append(r"\midrule")

    sorted_models = sorted(groups.items(), key=lambda x: -len(x[1]))
    for model, gp_pairs in sorted_models:
        d_eco = []; m_eco = []; d_sus = []; m_sus = []
        d_exec = 0; m_exec = 0; n_exec = 0
        for pair in gp_pairs:
            de = get_eco(pair["direct"]); me = get_eco(pair["mediated"])
            ds = get_sus(pair["direct"]); ms = get_sus(pair["mediated"])
            if de is not None and me is not None:
                d_eco.append(de); m_eco.append(me)
            if ds is not None and ms is not None:
                d_sus.append(ds); m_sus.append(ms)
            d_exec += 1 if get_exe(pair["direct"]) else 0
            m_exec += 1 if get_exe(pair["mediated"]) else 0
            n_exec += 1

        n = len(gp_pairs)
        if n < 3:
            continue

        def eco_str(vals):
            if not vals: return "N/A"
            m = sum(vals)/len(vals)
            sd = sqrt(sum((x-m)**2 for x in vals)/(len(vals)-1)) if len(vals)>1 else 0
            return f"{m:.2f}$\\pm${sd:.2f}"

        def sus_str(vals):
            if not vals: return "N/A"
            m = sum(vals)/len(vals)
            sd = sqrt(sum((x-m)**2 for x in vals)/(len(vals)-1)) if len(vals)>1 else 0
            return f"{m:.2f}$\\pm${sd:.2f}"

        d_eco_s = eco_str(d_eco); m_eco_s = eco_str(m_eco)
        d_sus_s = sus_str(d_sus); m_sus_s = sus_str(m_sus)

        # Bold which is better (lower eco = better, higher sus = better)
        if d_eco and m_eco and sum(d_eco)/len(d_eco) < sum(m_eco)/len(m_eco):
            d_eco_s = f"\\textbf{{{d_eco_s}}}"
        elif d_eco and m_eco:
            m_eco_s = f"\\textbf{{{m_eco_s}}}"

        if d_sus and m_sus and sum(d_sus)/len(d_sus) > sum(m_sus)/len(m_sus):
            d_sus_s = f"\\textbf{{{d_sus_s}}}"
        elif d_sus and m_sus:
            m_sus_s = f"\\textbf{{{m_sus_s}}}"

        d_ex_s = f"{d_exec/n_exec*100:.0f}\\%" if n_exec else "N/A"
        m_ex_s = f"{m_exec/n_exec*100:.0f}\\%" if n_exec else "N/A"
        if d_exec > m_exec: d_ex_s = f"\\textbf{{{d_ex_s}}}"
        elif m_exec > d_exec: m_ex_s = f"\\textbf{{{m_ex_s}}}"

        model_label = model.replace("_", "\\_")
        lines.append(f"{model_label} & {n} & {d_eco_s} & {m_eco_s} & {d_sus_s} & {m_sus_s} & {d_ex_s} & {m_ex_s} \\\\")

    lines.append(r"\bottomrule")
    lines.append(r"\end{tabular}")
    lines.append(r"\end{table}")
    return "\n".join(lines)


# ══════════════════════════════════════════════════════════════════════════════
# TABLE 4: Mediation Analysis
# ══════════════════════════════════════════════════════════════════════════════

def build_mediation_table():
    # Load pre-computed mediation results
    med_path = ANALYSIS_DIR / "mediation_results.csv"
    if not med_path.exists():
        return "% Mediation results not yet computed"

    med_rows = read_csv_rows(med_path)
    lines = []
    lines.append(r"\begin{table}[htbp]")
    lines.append(r"\centering")
    lines.append(r"\caption{Mediation analysis: Does executability mediate the effect of "
                 r"generation route on sustainability? Path $a$: route $\rightarrow$ executability. "
                 r"Path $b$: executability $\rightarrow$ sustainability (controlling for route). "
                 r"Path $c'$: direct effect of route on sustainability (controlling for executability). "
                 r"Indirect effect $= a \\times b$. Proportion mediated $= (a \\times b) / c$.")
    lines.append(r"\label{tab:mediation}")
    lines.append(r"\small")
    lines.append(r"\begin{tabular}{l c c c c c}")
    lines.append(r"\toprule")
    lines.append(r"Metric & Total ($c$) & Direct ($c'$) & Indirect ($ab$) & \% Mediated & Mediation Sig? \\")
    lines.append(r"\midrule")

    for mr in med_rows:
        metric = mr.get("label", mr.get("metric", ""))
        c_val = mr.get("path_c_total_effect", "")
        cp_val = mr.get("path_cp_direct_effect", "")
        ind_val = mr.get("indirect_effect", "")
        prop = mr.get("proportion_mediated", "")
        if prop and prop != "None":
            prop_str = f"{float(prop)*100:.1f}\\%"
        else:
            prop_str = "N/A"

        # Check if mediation is significant (path a and path b both significant)
        a_p = float(mr.get("path_a_p_value", "1") or "1")
        b_p = float(mr.get("path_b_p_value", "1") or "1")
        sig = "Yes" if (a_p < 0.05 and b_p < 0.05) else "No"

        lines.append(f"{metric} & {c_val} & {cp_val} & {ind_val} & {prop_str} & {sig} \\\\")

    lines.append(r"\bottomrule")
    lines.append(r"\end{tabular}")
    lines.append(r"\end{table}")
    return "\n".join(lines)


# ══════════════════════════════════════════════════════════════════════════════
# TABLE 5: Evidence Tier Summary
# ══════════════════════════════════════════════════════════════════════════════

def build_evidence_table():
    lines = []
    lines.append(r"\begin{table}[htbp]")
    lines.append(r"\centering")
    lines.append(r"\caption{PISCES evidence tiers achieved by route. "
                 r"Numbers indicate how many artifacts reached each measurement tier.}")
    lines.append(r"\label{tab:evidence-tiers}")
    lines.append(r"\begin{tabular}{l r r r}")
    lines.append(r"\toprule")
    lines.append(r"Evidence Tier & Direct & Mediated & Total \\")
    lines.append(r"\midrule")

    tiers = defaultdict(lambda: {"direct": 0, "mediated": 0})
    for r in rows:
        route = r.get("route_family", "")
        tier = r.get("pisces_evidence_measurement_kind", "unknown")
        if route in tiers:
            tiers[tier][route] = tiers[tier].get(route, 0) + 1

    tier_order = ["static", "import_build", "representative_runtime", "sample_runtime", "native_runtime"]
    tier_labels = {
        "static": "Static Heuristic Only",
        "import_build": "Import/Build Carbon",
        "representative_runtime": "Representative Runtime",
        "sample_runtime": "Sample Runtime",
        "native_runtime": "Native Runtime",
    }

    for tier in tier_order:
        d = tiers.get(tier, {}).get("direct", 0)
        m = tiers.get(tier, {}).get("mediated", 0)
        label = tier_labels.get(tier, tier)
        lines.append(f"{label} & {d} & {m} & {d+m} \\\\")

    lines.append(r"\bottomrule")
    lines.append(r"\end{tabular}")
    lines.append(r"\end{table}")
    return "\n".join(lines)


# ── Main ─────────────────────────────────────────────────────────────────────
if __name__ == "__main__":
    ensure_dir = ANALYSIS_DIR.mkdir(parents=True, exist_ok=True)

    sections = []
    sections.append("% Auto-generated LaTeX tables for ChX_sustainability_analysis.tex")
    sections.append("% Generated by scripts/generate_latex_tables.py")
    sections.append("")

    sections.append(build_overall_table())
    sections.append("")
    sections.append(build_orchestrator_table())
    sections.append("")
    sections.append(build_model_table())
    sections.append("")
    sections.append(build_mediation_table())
    sections.append("")
    sections.append(build_evidence_table())

    out_path = ANALYSIS_DIR / "latex_tables.tex"
    out_path.write_text("\n\n".join(sections), encoding="utf-8")
    print(f"LaTeX tables written to {out_path}")
