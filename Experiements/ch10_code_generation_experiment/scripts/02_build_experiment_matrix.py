#!/usr/bin/env python3
from __future__ import annotations

import argparse
from pathlib import Path
from typing import Any

from _common import WORKSPACE_ROOT, canonical_path, load_env_file, load_pipeline_rows, read_csv_rows, read_json, truthy, write_csv_rows, write_json


def load_configs() -> tuple[dict[str, Any], dict[str, Any], dict[str, Any]]:
    config_root = WORKSPACE_ROOT / "configs"
    return (
        read_json(config_root / "targets.json"),
        read_json(config_root / "methods.json"),
        read_json(config_root / "study_design.json"),
    )


def select_pipelines(scope: str) -> list[dict[str, str]]:
    rows = load_pipeline_rows()
    scored = [row for row in rows if row.get("annotation_status") in {"accepted_gold", "pilot_complete"}]
    if scope == "pilots":
        return [row for row in scored if row.get("annotation_status") == "pilot_complete"]
    if scope == "all40":
        return scored
    raise ValueError(f"unsupported pipeline scope: {scope}")


def load_models(selector: str, models_file: Path) -> list[dict[str, str]]:
    if not models_file.exists():
        raise SystemExit(
            f"Model catalog not found: {models_file}\n"
            "Run scripts/01_discover_deepinfra_models.py first, or pass --models-file explicitly."
        )
    rows = read_csv_rows(models_file)
    if selector == "all_screening_eligible":
        return [row for row in rows if truthy(row.get("screening_eligible"))]
    if selector == "stratified_core_subset":
        return [row for row in rows if truthy(row.get("recommended_for_core"))]
    raise ValueError(f"unsupported model selector: {selector}")


def resolve_method_map(method_config: dict[str, Any]) -> dict[str, dict[str, Any]]:
    return {method["id"]: method for method in method_config["methods"]}


def resolve_target_map(target_config: dict[str, Any]) -> dict[str, dict[str, Any]]:
    return {target["id"]: target for target in target_config["targets"]}


def input_path_for_method(pipeline_row: dict[str, str], method_row: dict[str, Any]) -> str:
    if method_row["route_family"] == "direct":
        return canonical_path(pipeline_row.get("canonical_intent_file"))
    return canonical_path(pipeline_row.get("gold_opos_file"))


def is_supported(target_row: dict[str, Any], method_row: dict[str, Any]) -> bool:
    if method_row["route_family"] == "direct":
        return bool(target_row.get("direct_supported"))
    return bool(target_row.get("mediated_supported"))


def build_rows(
    *,
    phase: str,
    run_id: str,
    targets_cfg: dict[str, Any],
    methods_cfg: dict[str, Any],
    study_cfg: dict[str, Any],
    models_file: Path,
) -> list[dict[str, Any]]:
    phase_cfg = study_cfg[phase]
    pipelines = select_pipelines(phase_cfg["pipeline_scope"])
    models = load_models(phase_cfg["model_selector"], models_file)
    target_map = resolve_target_map(targets_cfg)
    method_map = resolve_method_map(methods_cfg)

    rows: list[dict[str, Any]] = []
    experiment_index = 1
    for pipeline in pipelines:
        for target_id in phase_cfg["targets"]:
            target = target_map[target_id]
            for method_id in phase_cfg["methods"]:
                method = method_map[method_id]
                if not is_supported(target, method):
                    continue
                for model in models:
                    for replicate in range(1, int(phase_cfg["replicates"]) + 1):
                        experiment_id = f"{phase}_{run_id}_{experiment_index:05d}"
                        rows.append(
                            {
                                "experiment_id": experiment_id,
                                "phase": phase,
                                "run_id": run_id,
                                "pipeline_id": pipeline["pipeline_id"],
                                "annotation_status": pipeline["annotation_status"],
                                "target": target["id"],
                                "target_version": target["target_version"],
                                "artifact_family": target["artifact_family"],
                                "method_id": method["id"],
                                "route_family": method["route_family"],
                                "input_kind": method["input_kind"],
                                "input_file": input_path_for_method(pipeline, method),
                                "model_id": model["model_id"],
                                "model_family": model["family"],
                                "model_tier": model["tier"],
                                "model_architecture": model["architecture_style"],
                                "replicate": replicate,
                                "first_pass_only": method["first_pass_only"],
                                "enabled": True,
                            }
                        )
                        experiment_index += 1
    return rows


def summarize(rows: list[dict[str, Any]]) -> dict[str, Any]:
    unique_pipelines = sorted({row["pipeline_id"] for row in rows})
    unique_targets = sorted({row["target"] for row in rows})
    unique_methods = sorted({row["method_id"] for row in rows})
    unique_models = sorted({row["model_id"] for row in rows})
    return {
        "total_runs": len(rows),
        "pipelines": len(unique_pipelines),
        "targets": unique_targets,
        "methods": unique_methods,
        "models": len(unique_models),
    }


def main() -> None:
    parser = argparse.ArgumentParser(description="Build the Chapter 10 experiment matrix.")
    parser.add_argument("--phase", choices=["screening", "core", "portability_extension"], required=True)
    parser.add_argument("--run-id", required=True)
    parser.add_argument(
        "--models-file",
        default=str(WORKSPACE_ROOT / "manifests" / "deepinfra_models_latest.csv"),
        help="CSV produced by 01_discover_deepinfra_models.py",
    )
    args = parser.parse_args()

    load_env_file()
    targets_cfg, methods_cfg, study_cfg = load_configs()
    rows = build_rows(
        phase=args.phase,
        run_id=args.run_id,
        targets_cfg=targets_cfg,
        methods_cfg=methods_cfg,
        study_cfg=study_cfg,
        models_file=Path(args.models_file),
    )

    manifest_dir = WORKSPACE_ROOT / "manifests"
    result_dir = WORKSPACE_ROOT / "results" / args.run_id
    fieldnames = [
        "experiment_id",
        "phase",
        "run_id",
        "pipeline_id",
        "annotation_status",
        "target",
        "target_version",
        "artifact_family",
        "method_id",
        "route_family",
        "input_kind",
        "input_file",
        "model_id",
        "model_family",
        "model_tier",
        "model_architecture",
        "replicate",
        "first_pass_only",
        "enabled",
    ]
    out_csv = manifest_dir / f"{args.run_id}_{args.phase}_matrix.csv"
    write_csv_rows(out_csv, rows, fieldnames)
    write_json(result_dir / f"{args.phase}_matrix_summary.json", summarize(rows))

    print(f"Wrote {len(rows)} experiment rows to {out_csv}")
    print(f"Wrote summary to {result_dir / f'{args.phase}_matrix_summary.json'}")


if __name__ == "__main__":
    main()
