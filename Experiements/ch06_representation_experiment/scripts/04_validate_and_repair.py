#!/usr/bin/env python3
"""Validate raw PipeSpec outputs and run bounded correction when needed."""

from __future__ import annotations

import argparse
import os
import re
from pathlib import Path
from typing import Any

from _toolchain import (
    ROOT,
    command_path,
    ensure_toolchain,
    get_manifest_row,
    load_local_env,
    load_models,
    load_run_matrix,
    merge_run_rows,
    read_json,
    run_command,
    run_dir,
    write_json,
    write_run_matrix,
)


DEFAULT_BASE_URL = "https://api.deepinfra.com/v1/openai"
STUB_IO_SPEC = [
    {
        "name": "unknown_input",
        "direction": "input",
        "kind": "file",
        "format": "unknown",
        "path_pattern": None,
        "connection_id": None,
    }
]


def parse_args() -> argparse.Namespace:
    load_local_env()
    parser = argparse.ArgumentParser()
    parser.add_argument("--pipeline-id")
    parser.add_argument("--model-id")
    parser.add_argument("--run-id")
    parser.add_argument("--provider", default="deepinfra")
    parser.add_argument("--api-key-env", default="DEEPINFRA_TOKEN")
    parser.add_argument("--base-url", default=os.environ.get("DEEPINFRA_BASE_URL", DEFAULT_BASE_URL))
    return parser.parse_args()


def select_rows(args: argparse.Namespace) -> list[dict[str, str]]:
    rows = load_run_matrix()
    selected = []
    for row in rows:
        if args.pipeline_id and row["pipeline_id"] != args.pipeline_id:
            continue
        if args.model_id and row["model_id"] != args.model_id:
            continue
        if args.run_id and row["run_id"] != args.run_id:
            continue
        selected.append(row)
    return selected


def _infer_type(value: Any) -> str:
    if isinstance(value, bool):
        return "boolean"
    if isinstance(value, int):
        return "integer"
    if isinstance(value, float):
        return "float"
    if isinstance(value, list):
        return "array"
    if isinstance(value, dict):
        return "object"
    if isinstance(value, str) and re.match(r"\d{4}-\d{2}-\d{2}", value):
        return "datetime"
    return "string"


def _is_param_spec(value: Any) -> bool:
    return (
        isinstance(value, dict)
        and {"description", "type", "default", "required"}.issubset(value.keys())
    )


def _to_param_spec(key: str, value: Any) -> dict[str, Any]:
    if _is_param_spec(value):
        return value
    if isinstance(value, dict) and set(value.keys()) == {"value"}:
        value = value["value"]
    return {
        "description": key.replace("_", " ").capitalize(),
        "type": _infer_type(value),
        "default": value,
        "required": False,
        "constraints": None,
    }


def _normalize_parameters(raw_params: dict[str, Any]) -> dict[str, Any]:
    result: dict[str, Any] = {
        "pipeline": {},
        "schedule": {},
        "execution": {},
        "components": {},
        "environment": {},
    }

    for top_key in ("pipeline", "schedule", "execution"):
        section = raw_params.get(top_key, {})
        if isinstance(section, dict):
            result[top_key] = {k: _to_param_spec(k, v) for k, v in section.items()}

    comp_section = raw_params.get("components", {})
    if isinstance(comp_section, dict):
        for comp_id, comp_params in comp_section.items():
            if isinstance(comp_params, dict):
                result["components"][comp_id] = {
                    k: _to_param_spec(k, v) for k, v in comp_params.items()
                }

    env_section = raw_params.get("environment", {})
    if isinstance(env_section, dict):
        for key, value in env_section.items():
            spec = _to_param_spec(key, value)
            spec.setdefault("associated_component_id", None)
            result["environment"][key] = spec

    return result


def _normalize_identifier(value: str) -> str:
    cleaned = re.sub(r"[^A-Za-z0-9_-]+", "_", value).strip("_")
    if not cleaned:
        return "artifact"
    if not re.match(r"^[A-Za-z]", cleaned):
        cleaned = f"artifact_{cleaned}"
    return cleaned


def _flatten_lineage_value(value: Any) -> Any:
    if isinstance(value, dict):
        for key in ("id", "artifact_name", "name", "connection_id"):
            if value.get(key):
                return _normalize_identifier(str(value[key]))
    if isinstance(value, str):
        return _normalize_identifier(value)
    return value


def _normalize_connection_type(value: str) -> str:
    mapping = {
        "ftp": "filesystem",
        "sftp": "filesystem",
        "object_storage": "object_store",
        "cloud_storage": "object_store",
        "s3": "object_store",
        "email": "smtp",
        "http_api": "api",
        "cloud_service": "other",
    }
    return mapping.get(value, value)


def _normalize_data_lineage(doc: dict[str, Any]) -> bool:
    integrations = doc.get("integrations")
    if not isinstance(integrations, dict):
        return False
    data_lineage = integrations.get("data_lineage")
    if not isinstance(data_lineage, dict):
        return False

    changed = False
    for key in ("sources", "sinks", "intermediate_datasets"):
        values = data_lineage.get(key)
        if not isinstance(values, list):
            continue
        flattened = [
            _flatten_lineage_value(value)
            for value in values
        ]
        if flattened != values:
            data_lineage[key] = flattened
            changed = True
    return changed


def _normalize_structure(doc: dict[str, Any]) -> bool:
    changed = False

    if "notes" in doc:
        doc.pop("notes", None)
        changed = True

    components = doc.get("components")
    if isinstance(components, list):
        for component in components:
            if not isinstance(component, dict):
                continue
            io_spec = component.get("io_spec")
            if not isinstance(io_spec, list):
                continue
            if not io_spec:
                component["io_spec"] = [dict(item) for item in STUB_IO_SPEC]
                changed = True
                continue
            for io_entry in io_spec:
                if not isinstance(io_entry, dict):
                    continue
                name = io_entry.get("name")
                if isinstance(name, str):
                    normalized_name = _normalize_identifier(name)
                    if normalized_name != name:
                        io_entry["name"] = normalized_name
                        changed = True

    integrations = doc.get("integrations")
    if isinstance(integrations, dict):
        connections = integrations.get("connections")
        if isinstance(connections, list):
            for connection in connections:
                if not isinstance(connection, dict):
                    continue
                connection_type = connection.get("type")
                if isinstance(connection_type, str):
                    normalized_type = _normalize_connection_type(connection_type)
                    if normalized_type != connection_type:
                        connection["type"] = normalized_type
                        changed = True
                if connection.get("direction") == "input_output":
                    connection["direction"] = "both"
                    changed = True

    return changed


def _normalized_copy(input_path: Path, output_path: Path) -> Path:
    doc = read_json(input_path)
    if not isinstance(doc, dict):
        return input_path
    changed = False
    if _normalize_structure(doc):
        changed = True
    params = doc.get("parameters")
    if not isinstance(params, dict):
        changed = _normalize_data_lineage(doc)
        if not changed:
            return input_path
    else:
        normalized = _normalize_parameters(params)
        if normalized != params:
            doc["parameters"] = normalized
            changed = True
        if _normalize_data_lineage(doc):
            changed = True
    if not changed:
        return input_path
    write_json(output_path, doc)
    return output_path


def main() -> None:
    args = parse_args()
    ensure_toolchain()
    load_local_env()
    validate_cli = command_path("pipespec")
    model_by_id = {model["id"]: model for model in load_models()}
    rows = select_rows(args)
    updated: list[dict[str, str]] = []

    for row in rows:
        raw_output = Path(row["raw_output_file"])
        if not raw_output.exists():
            row["status"] = "missing_raw_output"
            row["repaired_output_file"] = ""
            updated.append(row)
            continue

        work_dir = run_dir(row["pipeline_id"], row["model_id"], row["run_id"])
        validation_dir = work_dir / "validation"
        repaired_dir = work_dir / "repaired"
        validation_dir.mkdir(parents=True, exist_ok=True)
        repaired_dir.mkdir(parents=True, exist_ok=True)

        raw_report = validation_dir / "raw_validation.json"
        autofixed_output = repaired_dir / "autofixed.pipespec.json"
        raw_validate = run_command(
            [
                validate_cli,
                "validate",
                raw_output,
                "--semantic",
                "--report",
                raw_report,
                "--report-format",
                "json",
                "--autofix",
                "--autofix-out",
                autofixed_output,
            ],
            capture_output=True,
        )
        candidate = autofixed_output if autofixed_output.exists() else raw_output
        normalized_candidate = repaired_dir / "normalized_candidate.pipespec.json"
        candidate = _normalized_copy(candidate, normalized_candidate)
        repaired_report = validation_dir / "repaired_validation.json"
        candidate_validate = run_command(
            [
                validate_cli,
                "validate",
                candidate,
                "--semantic",
                "--report",
                repaired_report,
                "--report-format",
                "json",
            ],
            capture_output=True,
        )
        candidate_ok = repaired_report.exists() and read_json(repaired_report).get("ok", False)

        row["validation_report_file"] = str(raw_report)
        row["repaired_validation_report_file"] = str(repaired_report)
        row["repaired_output_file"] = ""

        if candidate_ok:
            row["repaired_output_file"] = str(candidate)
            row["status"] = "pipespec_valid"
            row["notes"] = (candidate_validate.stderr or candidate_validate.stdout or "").strip()
            updated.append(row)
            continue

        manifest_row = get_manifest_row(row["pipeline_id"])
        description = ROOT / manifest_row["canonical_intent_file"]
        repaired_output = repaired_dir / "repaired_llm.pipespec.json"
        model = model_by_id[row["model_id"]]
        correct_proc = run_command(
            [
                validate_cli,
                "correct",
                "--in",
                candidate,
                "--out",
                repaired_output,
                "--description",
                description,
                "--provider",
                args.provider,
                "--model",
                model["model_name"],
                "--api-key-env",
                args.api_key_env,
                "--base-url",
                args.base_url,
                "--temperature",
                "0.0",
                "--semantic",
            ],
            capture_output=True,
        )

        normalized_repaired_output = repaired_dir / "normalized_repaired_llm.pipespec.json"
        validation_target = _normalized_copy(repaired_output, normalized_repaired_output)
        final_report = validation_dir / "final_validation.json"
        final_validate = run_command(
            [
                validate_cli,
                "validate",
                validation_target,
                "--semantic",
                "--report",
                final_report,
                "--report-format",
                "json",
            ],
            capture_output=True,
        )
        final_ok = final_report.exists() and read_json(final_report).get("ok", False)
        row["repaired_validation_report_file"] = str(final_report)
        if final_ok:
            row["repaired_output_file"] = str(validation_target)
        row["status"] = "pipespec_valid" if final_ok else "repair_failed"
        row["notes"] = (correct_proc.stderr or correct_proc.stdout or final_validate.stderr or "").strip()
        updated.append(row)

    merged = merge_run_rows(load_run_matrix(), updated)
    write_run_matrix(merged)
    print(f"Updated {len(updated)} rows in {ROOT / 'manifests' / 'run_matrix.csv'}")


if __name__ == "__main__":
    main()
