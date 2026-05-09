#!/usr/bin/env python3
from __future__ import annotations

import argparse
import csv
import math
from collections import defaultdict
from pathlib import Path


ROOT = Path("/Users/abubakarialidu/Desktop/Plan for thesis/Experiements/ch08_orchestrator_analysis")
COLORS = {"airflow": "#1f77b4", "dagster": "#2ca02c", "prefect": "#ff7f0e"}
LABELS = {"airflow": "Airflow", "dagster": "Dagster", "prefect": "Prefect"}


def read_csv(path: Path) -> list[dict[str, str]]:
    with path.open(newline="", encoding="utf-8") as handle:
        return list(csv.DictReader(handle))


def ensure_dir(path: Path) -> None:
    path.mkdir(parents=True, exist_ok=True)


def svg_wrap(width: int, height: int, body: str) -> str:
    return (
        f'<svg xmlns="http://www.w3.org/2000/svg" width="{width}" height="{height}" '
        f'viewBox="0 0 {width} {height}">'
        '<style>'
        'text{font-family:Helvetica,Arial,sans-serif;fill:#222;}'
        '.title{font-size:18px;font-weight:bold;}'
        '.axis{font-size:11px;}'
        '.legend{font-size:12px;}'
        '</style>'
        f"{body}</svg>"
    )


def write(path: Path, content: str) -> None:
    path.write_text(content, encoding="utf-8")


def make_bar_chart(data: list[tuple[str, float]], title: str, ylabel: str) -> str:
    width, height = 760, 420
    left, right, top, bottom = 70, 30, 50, 60
    plot_w = width - left - right
    plot_h = height - top - bottom
    max_y = max(v for _, v in data) if data else 1.0
    max_y = max(max_y, 1.0)
    bar_w = plot_w / max(len(data), 1)
    body = [f'<text class="title" x="{width/2}" y="28" text-anchor="middle">{title}</text>']
    body.append(f'<line x1="{left}" y1="{top+plot_h}" x2="{left+plot_w}" y2="{top+plot_h}" stroke="#333"/>')
    body.append(f'<line x1="{left}" y1="{top}" x2="{left}" y2="{top+plot_h}" stroke="#333"/>')
    for i, (label, value) in enumerate(data):
        x = left + i * bar_w + 18
        h = 0 if max_y == 0 else (value / max_y) * (plot_h - 10)
        y = top + plot_h - h
        color = COLORS[label]
        body.append(f'<rect x="{x}" y="{y}" width="{bar_w - 36}" height="{h}" fill="{color}" opacity="0.85"/>')
        body.append(f'<text class="axis" x="{x + (bar_w - 36)/2}" y="{top + plot_h + 18}" text-anchor="middle">{LABELS[label]}</text>')
        body.append(f'<text class="axis" x="{x + (bar_w - 36)/2}" y="{max(y - 6, 16)}" text-anchor="middle">{value:.1f}</text>')
    for tick in range(5):
        frac = tick / 4
        y = top + plot_h - frac * plot_h
        val = frac * max_y
        body.append(f'<line x1="{left-4}" y1="{y}" x2="{left}" y2="{y}" stroke="#333"/>')
        body.append(f'<text class="axis" x="{left-8}" y="{y+4}" text-anchor="end">{val:.0f}</text>')
    body.append(f'<text class="axis" x="20" y="{top + plot_h/2}" transform="rotate(-90 20 {top + plot_h/2})" text-anchor="middle">{ylabel}</text>')
    return svg_wrap(width, height, "".join(body))


def make_line_chart(series: dict[str, list[tuple[str, float]]], title: str, ylabel: str) -> str:
    width, height = 900, 460
    left, right, top, bottom = 70, 40, 50, 80
    plot_w = width - left - right
    plot_h = height - top - bottom
    all_points = [value for rows in series.values() for _, value in rows]
    max_y = max(all_points) if all_points else 1.0
    max_y = max(max_y, 1.0)
    all_dates = sorted({d for rows in series.values() for d, _ in rows})
    x_index = {d: i for i, d in enumerate(all_dates)}
    x_step = plot_w / max(len(all_dates) - 1, 1)
    body = [f'<text class="title" x="{width/2}" y="28" text-anchor="middle">{title}</text>']
    body.append(f'<line x1="{left}" y1="{top+plot_h}" x2="{left+plot_w}" y2="{top+plot_h}" stroke="#333"/>')
    body.append(f'<line x1="{left}" y1="{top}" x2="{left}" y2="{top+plot_h}" stroke="#333"/>')
    for tick in range(5):
        frac = tick / 4
        y = top + plot_h - frac * plot_h
        val = frac * max_y
        body.append(f'<line x1="{left-4}" y1="{y}" x2="{left}" y2="{y}" stroke="#333"/>')
        body.append(f'<text class="axis" x="{left-8}" y="{y+4}" text-anchor="end">{val:.0f}</text>')
    shown_dates = [all_dates[i] for i in range(0, len(all_dates), max(math.ceil(len(all_dates) / 8), 1))]
    if all_dates and all_dates[-1] not in shown_dates:
        shown_dates.append(all_dates[-1])
    for d in shown_dates:
        x = left + x_index[d] * x_step
        body.append(f'<line x1="{x}" y1="{top+plot_h}" x2="{x}" y2="{top+plot_h+4}" stroke="#333"/>')
        body.append(f'<text class="axis" x="{x}" y="{top+plot_h+18}" text-anchor="middle">{d}</text>')
    legend_x = left
    for key, rows in series.items():
        color = COLORS[key]
        points = []
        for d, value in rows:
            x = left + x_index[d] * x_step
            y = top + plot_h - (value / max_y) * plot_h
            points.append(f"{x},{y}")
        body.append(f'<polyline fill="none" stroke="{color}" stroke-width="2.5" points="{" ".join(points)}"/>')
        body.append(f'<rect x="{legend_x}" y="{height-30}" width="12" height="12" fill="{color}"/>')
        body.append(f'<text class="legend" x="{legend_x + 18}" y="{height-20}">{LABELS[key]}</text>')
        legend_x += 120
    body.append(f'<text class="axis" x="20" y="{top + plot_h/2}" transform="rotate(-90 20 {top + plot_h/2})" text-anchor="middle">{ylabel}</text>')
    return svg_wrap(width, height, "".join(body))


def main() -> None:
    parser = argparse.ArgumentParser(description="Plot Chapter 8 orchestrator analysis figures.")
    parser.add_argument("--run-id", required=True)
    args = parser.parse_args()

    run_dir = ROOT / "results" / args.run_id
    figures_dir = run_dir / "figures"
    ensure_dir(figures_dir)

    release_dir = run_dir / "release_frequency"
    exposure_dir = run_dir / "pypi_exposure"

    if not release_dir.exists():
        raise FileNotFoundError(f"Missing release_frequency directory: {release_dir}")
    if not exposure_dir.exists():
        raise FileNotFoundError(f"Missing pypi_exposure directory: {exposure_dir}")

    release_summary = next(release_dir.glob("*_summary.csv"))
    release_monthly = next(release_dir.glob("*_monthly_cadence.csv"))
    pypi_series = next(exposure_dir.glob("*_monthly_series.csv"))

    summary_rows = read_csv(release_summary)
    cadence_rows = read_csv(release_monthly)
    pypi_rows = read_csv(pypi_series)

    cadence_data = []
    for row in summary_rows:
        fw = row["framework"]
        cadence_data.append((fw, float(row["median_days_between"] or 0)))
    write(
        figures_dir / "release_cadence.svg",
        make_bar_chart(cadence_data, "Median Days Between Releases", "days"),
    )

    monthly_release_series: dict[str, list[tuple[str, float]]] = defaultdict(list)
    package_to_fw = {"apache-airflow": "airflow", "dagster": "dagster", "prefect": "prefect"}
    for row in cadence_rows:
        fw = package_to_fw.get(row["package"])
        if fw:
            monthly_release_series[fw].append((row["year_month"], float(row["total"])))
    write(
        figures_dir / "monthly_release_activity.svg",
        make_line_chart(monthly_release_series, "Monthly Release Activity", "releases"),
    )

    monthly_downloads: dict[tuple[str, str], float] = defaultdict(float)
    for row in pypi_rows:
        if row["is_core"].lower() != "true":
            continue
        monthly_downloads[(row["framework"], row["date"])] += float(row["downloads"])
    pypi_series_map: dict[str, list[tuple[str, float]]] = defaultdict(list)
    for (fw, date), downloads in sorted(monthly_downloads.items()):
        pypi_series_map[fw].append((date, downloads))
    write(
        figures_dir / "pypi_exposure.svg",
        make_line_chart(pypi_series_map, "Daily PyPI Exposure (Core Packages)", "downloads"),
    )

    findings = []
    findings.append("# Chapter 8 Companion Findings")
    findings.append("")
    findings.append("## Quick Read")
    findings.append("")
    for row in summary_rows:
        findings.append(
            f"- `{LABELS[row['framework']]}`: {row['total_releases']} releases in window, "
            f"median {row['median_days_between']} days between releases, "
            f"patch-to-minor ratio {row['patch_to_minor_ratio']}."
        )
    findings.append("")
    findings.append("## Interpretation")
    findings.append("")
    findings.append("- Faster stable-release cadence supports the claim that executability is version-sensitive.")
    findings.append("- Strong recent package-exposure signals support the choice of Airflow, Prefect, and Dagster as practical target orchestrators.")
    findings.append("- The figures should be used as contextual ecosystem signals, not as claims of platform superiority.")
    write(run_dir / "chapter8_findings.md", "\n".join(findings) + "\n")


if __name__ == "__main__":
    main()
