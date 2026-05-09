#!/usr/bin/env python3
"""Shared preservation-scoring helpers for Chapter 6 experiments."""

from __future__ import annotations

import csv
import json
from pathlib import Path
from typing import Any

from _toolchain import ROOT, load_manifest, load_run_matrix, read_json


VALID_RUN_STATUSES = {
    "pipespec_valid",
    "opos_valid",
    "opos_invalid",
    "opos_compile_failed",
}


def f1(precision: float, recall: float) -> float:
    if precision + recall == 0:
        return 0.0
    return 2 * precision * recall / (precision + recall)


def prf(gold: set[tuple[Any, ...]], pred: set[tuple[Any, ...]]) -> dict[str, float | int]:
    tp = len(gold & pred)
    precision = tp / len(pred) if pred else 0.0
    recall = tp / len(gold) if gold else 0.0
    return {
        "gold_count": len(gold),
        "pred_count": len(pred),
        "match_count": tp,
        "precision": precision,
        "recall": recall,
        "f1": f1(precision, recall),
    }


def component_set(doc: dict[str, Any]) -> set[tuple[Any, ...]]:
    return {
        (
            comp.get("id"),
            comp.get("category"),
            comp.get("executor_type"),
        )
        for comp in doc.get("components", [])
        if comp.get("id")
    }


def edge_set(doc: dict[str, Any]) -> set[tuple[Any, ...]]:
    return {
        (
            edge.get("from"),
            edge.get("to"),
            edge.get("edge_type", "success"),
        )
        for edge in (doc.get("flow_structure") or {}).get("edges", [])
        if edge.get("from") and edge.get("to")
    }


def io_set(doc: dict[str, Any]) -> set[tuple[Any, ...]]:
    items: set[tuple[Any, ...]] = set()
    for comp in doc.get("components", []):
        comp_id = comp.get("id")
        for io in comp.get("io_spec", []):
            items.add(
                (
                    comp_id,
                    io.get("direction"),
                    io.get("kind"),
                    io.get("format"),
                )
            )
    return items


def integration_set(doc: dict[str, Any]) -> set[tuple[Any, ...]]:
    return {
        (
            conn.get("id"),
            conn.get("type"),
            conn.get("direction"),
        )
        for conn in (doc.get("integrations") or {}).get("connections", [])
        if conn.get("id")
    }


def render_pct(value: float) -> str:
    return f"{value * 100:.1f}"


def find_manifest_row(pipeline_id: str) -> dict[str, str]:
    for row in load_manifest():
        if row["pipeline_id"] == pipeline_id:
            return row
    raise KeyError(f"Unknown pipeline_id: {pipeline_id}")


def scoring_ready_manifest_rows(scope: str) -> list[dict[str, str]]:
    rows = load_manifest()
    if scope == "pilot":
        allowed_statuses = {"pilot_complete"}
    elif scope == "accepted":
        allowed_statuses = {"accepted_gold"}
    elif scope == "ready":
        allowed_statuses = {"pilot_complete", "accepted_gold"}
    else:
        raise ValueError(f"Unknown scope: {scope}")
    return [row for row in rows if row["annotation_status"] in allowed_statuses]


def best_row_for_pipeline(
    rows: list[dict[str, str]],
    pipeline_id: str,
    model_id: str,
    run_id: str | None = None,
) -> dict[str, str] | None:
    candidates = [
        row
        for row in rows
        if row["pipeline_id"] == pipeline_id
        and row["model_id"] == model_id
        and row["status"] in VALID_RUN_STATUSES
        and (row.get("repaired_output_file") or row.get("raw_output_file"))
        and (run_id is None or row["run_id"] == run_id)
        and pipespec_valid_for_scoring(row)
    ]
    if not candidates:
        return None
    return sorted(candidates, key=lambda row: row["run_id"])[-1]


def candidate_path(row: dict[str, str]) -> Path:
    return Path(row["repaired_output_file"] or row["raw_output_file"])


def _report_is_valid(report_path: Path) -> bool:
    if not report_path.exists():
        return False
    try:
        payload = read_json(report_path)
    except json.JSONDecodeError:
        return False
    if isinstance(payload.get("ok"), bool):
        return bool(payload["ok"])
    summary = payload.get("summary")
    if isinstance(summary, dict) and isinstance(summary.get("valid"), bool):
        return bool(summary["valid"])
    return False


def pipespec_valid_for_scoring(row: dict[str, str]) -> bool:
    preferred = [
        row.get("repaired_validation_report_file", ""),
        row.get("validation_report_file", ""),
    ]
    for rel in preferred:
        if rel:
            if _report_is_valid(Path(rel)):
                return True
    return row.get("status") in {"pipespec_valid", "opos_valid"}


def score_pipeline(gold_path: Path, pred_path: Path) -> dict[str, dict[str, float | int]]:
    gold_doc = read_json(gold_path)
    pred_doc = read_json(pred_path)
    return {
        "component_preservation": prf(component_set(gold_doc), component_set(pred_doc)),
        "edge_preservation": prf(edge_set(gold_doc), edge_set(pred_doc)),
        "io_preservation": prf(io_set(gold_doc), io_set(pred_doc)),
        "integration_preservation": prf(integration_set(gold_doc), integration_set(pred_doc)),
    }


def write_preservation_outputs(
    *,
    output_prefix: str,
    model_id: str,
    scope: str,
    results: list[dict[str, Any]],
    missing: list[dict[str, str]],
) -> None:
    metrics_dir = ROOT / "results" / "metrics"
    metrics_dir.mkdir(parents=True, exist_ok=True)

    metric_keys = [
        "component_preservation",
        "edge_preservation",
        "io_preservation",
        "integration_preservation",
    ]
    averages = {}
    if results:
        for key in metric_keys:
            averages[key] = {
                "macro_precision": sum(r[key]["precision"] for r in results) / len(results),
                "macro_recall": sum(r[key]["recall"] for r in results) / len(results),
                "macro_f1": sum(r[key]["f1"] for r in results) / len(results),
            }

    payload = {
        "model_id": model_id,
        "scope": scope,
        "pipelines_scored": len(results),
        "missing_predictions": missing,
        "macro_averages": averages,
        "results": results,
    }
    (metrics_dir / f"{output_prefix}.json").write_text(
        json.dumps(payload, indent=2, sort_keys=True) + "\n",
        encoding="utf-8",
    )

    csv_path = metrics_dir / f"{output_prefix}.csv"
    with csv_path.open("w", newline="", encoding="utf-8") as handle:
        writer = csv.DictWriter(
            handle,
            fieldnames=[
                "pipeline_id",
                "run_id",
                "task_f1",
                "edge_f1",
                "io_f1",
                "integration_f1",
                "task_precision",
                "task_recall",
                "edge_precision",
                "edge_recall",
                "io_precision",
                "io_recall",
                "integration_precision",
                "integration_recall",
            ],
        )
        writer.writeheader()
        for result in results:
            writer.writerow(
                {
                    "pipeline_id": result["pipeline_id"],
                    "run_id": result["run_id"],
                    "task_f1": f"{result['component_preservation']['f1']:.4f}",
                    "edge_f1": f"{result['edge_preservation']['f1']:.4f}",
                    "io_f1": f"{result['io_preservation']['f1']:.4f}",
                    "integration_f1": f"{result['integration_preservation']['f1']:.4f}",
                    "task_precision": f"{result['component_preservation']['precision']:.4f}",
                    "task_recall": f"{result['component_preservation']['recall']:.4f}",
                    "edge_precision": f"{result['edge_preservation']['precision']:.4f}",
                    "edge_recall": f"{result['edge_preservation']['recall']:.4f}",
                    "io_precision": f"{result['io_preservation']['precision']:.4f}",
                    "io_recall": f"{result['io_preservation']['recall']:.4f}",
                    "integration_precision": f"{result['integration_preservation']['precision']:.4f}",
                    "integration_recall": f"{result['integration_preservation']['recall']:.4f}",
                }
            )

    md_path = metrics_dir / f"{output_prefix}.md"
    lines = [
        "| Pipeline | Run | Task F1 | Edge F1 | I/O F1 | Integration F1 |",
        "|---|---:|---:|---:|---:|---:|",
    ]
    for result in results:
        lines.append(
            "| {pipeline} | {run_id} | {task} | {edge} | {io} | {integration} |".format(
                pipeline=result["pipeline_id"],
                run_id=result["run_id"],
                task=render_pct(result["component_preservation"]["f1"]),
                edge=render_pct(result["edge_preservation"]["f1"]),
                io=render_pct(result["io_preservation"]["f1"]),
                integration=render_pct(result["integration_preservation"]["f1"]),
            )
        )
    if missing:
        lines.extend(
            [
                "",
                "Missing predictions:",
                "| Pipeline | Reason |",
                "|---|---|",
            ]
        )
        for item in missing:
            lines.append(f"| {item['pipeline_id']} | {item['reason']} |")
    md_path.write_text("\n".join(lines) + "\n", encoding="utf-8")
