#!/usr/bin/env python3
"""Run custom PipeSpec-v1 extraction with DeepInfra JSON mode and local validation."""

from __future__ import annotations

import argparse
import json
import os
import re
from pathlib import Path
from typing import Any

from openai import OpenAI
from pipespec_validator import load_canonical_schema, validate_dict

from _toolchain import (
    ROOT,
    ensure_toolchain,
    load_local_env,
    load_manifest,
    load_models,
    load_run_matrix,
    load_study_config,
    merge_run_rows,
    print_json,
    run_dir,
    write_run_matrix,
)


DEFAULT_BASE_URL = "https://api.deepinfra.com/v1/openai"
DEFAULT_MAX_TOKENS = 20000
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


def _infer_param_type(value: Any) -> str:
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
    if isinstance(value, str) and len(value) >= 10 and value[4:5] == "-" and value[7:8] == "-":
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
        "type": _infer_param_type(value),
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


def _infer_complexity(component_count: int) -> str:
    if component_count <= 3:
        return "low"
    if component_count <= 7:
        return "medium"
    return "high"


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


def _normalize_candidate(doc: dict[str, Any]) -> tuple[dict[str, Any], bool]:
    normalized = json.loads(json.dumps(doc))
    changed = False

    if "notes" in normalized:
        normalized.pop("notes", None)
        changed = True

    pipeline_summary = normalized.get("pipeline_summary")
    if isinstance(pipeline_summary, dict) and "complexity" not in pipeline_summary:
        component_count = len(normalized.get("components", [])) if isinstance(normalized.get("components"), list) else 0
        pipeline_summary["complexity"] = _infer_complexity(component_count)
        changed = True

    components = normalized.get("components")
    if isinstance(components, list):
        for component in components:
            if not isinstance(component, dict):
                continue
            io_spec = component.get("io_spec")
            if not isinstance(io_spec, list):
                continue
            if not io_spec:
                component["io_spec"] = json.loads(json.dumps(STUB_IO_SPEC))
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

    params = normalized.get("parameters")
    if isinstance(params, dict):
        normalized_params = _normalize_parameters(params)
        if normalized_params != params:
            normalized["parameters"] = normalized_params
            changed = True

    integrations = normalized.get("integrations")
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
                direction = connection.get("direction")
                if direction == "input_output":
                    connection["direction"] = "both"
                    changed = True
        data_lineage = integrations.get("data_lineage")
        if isinstance(data_lineage, dict):
            for key in ("sources", "sinks", "intermediate_datasets"):
                values = data_lineage.get(key)
                if isinstance(values, list):
                    flattened = [
                        _flatten_lineage_value(value)
                        for value in values
                    ]
                    if flattened != values:
                        data_lineage[key] = flattened
                        changed = True

    return normalized, changed


def parse_args() -> argparse.Namespace:
    load_local_env()
    study = load_study_config()
    env_max_tokens = os.environ.get("CH06_DEFAULT_MAX_TOKENS")
    default_max_tokens = int(
        env_max_tokens or study.get("run_policy", {}).get("default_max_tokens", DEFAULT_MAX_TOKENS)
    )
    parser = argparse.ArgumentParser()
    parser.add_argument("--pipeline-id")
    parser.add_argument("--model-id")
    parser.add_argument("--run-id", default=os.environ.get("CH06_DEFAULT_RUN_ID", "run01"))
    parser.add_argument("--api-key-env", default="DEEPINFRA_TOKEN")
    parser.add_argument("--base-url", default=os.environ.get("DEEPINFRA_BASE_URL", DEFAULT_BASE_URL))
    parser.add_argument("--attempts", type=int, default=4)
    parser.add_argument("--max-tokens", type=int, default=default_max_tokens)
    parser.add_argument("--temperature", type=float, default=0.0)
    parser.add_argument("--dry-run", action="store_true")
    return parser.parse_args()


def load_prompt_text() -> str:
    prompt_path = ROOT / "prompts" / "extract_pipespec.md"
    return prompt_path.read_text(encoding="utf-8").strip()


def build_schema_guidance() -> str:
    schema = load_canonical_schema()
    defs = schema.get("definitions", {})
    categories = defs.get("ComponentCategory", {}).get("enum", [])
    executors = defs.get("ExecutorType", {}).get("enum", [])
    flow_patterns = defs.get("FlowPattern", {}).get("enum", [])
    edge_types = defs.get("FlowEdge", {}).get("properties", {}).get("edge_type", {}).get("enum", [])
    node_kinds = defs.get("FlowNode", {}).get("properties", {}).get("kind", {}).get("enum", [])
    upstream_types = defs.get("UpstreamPolicy", {}).get("properties", {}).get("type", {}).get("enum", [])
    connection_types = defs.get("IntegrationConnection", {}).get("properties", {}).get("type", {}).get("enum", [])

    return f"""
PipeSpec v1 schema guidance:

- Top-level keys required exactly:
  - pipespec_version
  - metadata
  - pipeline_summary
  - components
  - flow_structure
  - parameters
  - integrations

- pipespec_version must be "1.0".

- pipeline_summary.flow_patterns allowed values:
  {", ".join(flow_patterns)}

- pipeline_summary.task_executors allowed values:
  {", ".join(executors)}

- components[].required keys:
  - id
  - name
  - category
  - executor_type
  - io_spec

- components[].category allowed values:
  {", ".join(categories)}

- components[].executor_type allowed values:
  {", ".join(executors)}

- components[].io_spec[] required keys:
  - name
  - direction
  - kind
  - format

- io_spec.direction allowed values:
  input, output

- io_spec.kind allowed values:
  file, table, api, object, stream

- flow_structure required keys:
  - pattern
  - entry_points
  - nodes
  - edges

- flow_structure.pattern allowed values:
  {", ".join(flow_patterns)}

- flow_structure.nodes is a map: node_id -> object.
- Each flow node required keys:
  - kind
  - component_type_id
  - upstream_policy
  - next_nodes

- flow node kind allowed values:
  {", ".join(node_kinds)}

- upstream_policy.type allowed values:
  {", ".join(upstream_types)}

- flow_structure.edges[] required keys:
  - from
  - to
  - edge_type

- edge_type allowed values:
  {", ".join(edge_types)}

- parameters required top-level keys:
  - pipeline
  - schedule
  - execution
  - components
  - environment

- integrations required top-level keys:
  - connections
  - data_lineage

- integrations.connections[] required keys:
  - id
  - name
  - type
  - config
  - authentication
  - used_by_components
  - direction

- integration type allowed values:
  {", ".join(connection_types)}

Important normalization rules:

- Do not use legacy fields such as mechanism, step_id, type/value pairs in io_spec, or informal steps/control_flow formats.
- Use components[], flow_structure.nodes, and flow_structure.edges.
- Every component id referenced in nodes or edges must be declared in components[].
- Every connection_id referenced in io_spec must exist in integrations.connections[].
- Return only one JSON object, no markdown, no commentary.
""".strip()


def build_json_skeleton() -> str:
    skeleton = {
        "pipespec_version": "1.0",
        "metadata": {
            "analysis_timestamp": "2026-01-01T00:00:00Z",
            "source_file": "canonical_intent.md",
            "llm_provider": "deepinfra",
            "llm_model": "MODEL_NAME",
        },
        "pipeline_summary": {
            "name": "pipeline_name",
            "description": "short grounded description",
            "flow_patterns": ["dag"],
            "task_executors": ["python"],
            "complexity": "medium",
        },
        "components": [
            {
                "id": "task_id",
                "name": "Task Name",
                "category": "Extractor",
                "description": "Grounded task purpose",
                "executor_type": "python",
                "executor_config": None,
                "io_spec": [
                    {
                        "name": "input_or_output_name",
                        "direction": "input",
                        "kind": "file",
                        "format": "csv",
                        "path_pattern": "path/or/uri",
                        "connection_id": "connection_id_or_null",
                    }
                ],
                "upstream_policy": {
                    "type": "all_success",
                    "description": "why this task runs",
                    "timeout_seconds": None,
                },
                "retry_policy": {
                    "max_attempts": 1,
                    "delay_seconds": 0,
                    "exponential_backoff": False,
                    "retry_on": [],
                },
                "concurrency": {
                    "supports_parallelism": False,
                    "supports_dynamic_mapping": False,
                    "map_over_param": None,
                    "max_parallel_instances": None,
                },
                "connections": [{"id": "connection_id_or_null", "type": "api", "purpose": "short purpose"}],
                "datasets": {"consumes": [], "produces": []},
            }
        ],
        "flow_structure": {
            "pattern": "dag",
            "entry_points": ["task_id"],
            "nodes": {
                "task_id": {
                    "kind": "Task",
                    "component_type_id": "task_id",
                    "upstream_policy": {"type": "all_success", "timeout_seconds": None},
                    "next_nodes": [],
                    "branch_config": None,
                    "sensor_config": None,
                    "parallel_config": None,
                }
            },
            "edges": [{"from": "task_a", "to": "task_b", "edge_type": "success", "condition": None, "metadata": {}}],
        },
        "parameters": {
            "pipeline": {},
            "schedule": {},
            "execution": {},
            "components": {},
            "environment": {},
        },
        "integrations": {
            "connections": [
                {
                    "id": "connection_id",
                    "name": "Connection Name",
                    "type": "api",
                    "config": {"base_url": "https://example.com", "protocol": "https"},
                    "authentication": {"type": "none"},
                    "used_by_components": ["task_id"],
                    "direction": "input",
                    "rate_limit": None,
                    "datasets": None,
                }
            ],
            "data_lineage": {"sources": [], "sinks": [], "intermediate_datasets": []},
        },
    }
    return json.dumps(skeleton, indent=2)


def load_model_client(api_key_env: str, base_url: str) -> OpenAI:
    api_key = os.environ.get(api_key_env)
    if not api_key:
        raise SystemExit(
            f"Environment variable {api_key_env} is not set.\n"
            f"Export it first, for example:\n  export {api_key_env}='...'"
        )
    return OpenAI(api_key=api_key, base_url=base_url)


def extract_json_object(text: str) -> dict[str, Any]:
    try:
        loaded = json.loads(text)
        if isinstance(loaded, dict):
            return loaded
    except json.JSONDecodeError:
        pass

    start = text.find("{")
    end = text.rfind("}")
    if start >= 0 and end > start:
        candidate = text[start : end + 1]
        loaded = json.loads(candidate)
        if isinstance(loaded, dict):
            return loaded
    raise ValueError("No JSON object found in model output.")


def summarize_errors(doc: dict[str, Any] | None, errors: list[str]) -> str:
    payload = {"candidate_present": doc is not None, "errors": errors[:30]}
    return json.dumps(payload, indent=2)


def build_messages(
    *,
    model_name: str,
    canonical_intent: str,
    prior_feedback: str | None,
) -> list[dict[str, str]]:
    instruction = load_prompt_text()
    schema_guidance = build_schema_guidance()
    skeleton = build_json_skeleton().replace("MODEL_NAME", model_name)

    user_parts = [
        instruction,
        schema_guidance,
        "Minimal JSON shape example (illustrative; fill with grounded case-specific values):",
        skeleton,
        "Canonical structured intent description:",
        canonical_intent,
    ]
    if prior_feedback:
        user_parts.extend(
            [
                "Previous candidate failed validation. Fix the following issues in the new candidate:",
                prior_feedback,
            ]
        )
    return [
        {
            "role": "system",
            "content": (
                "You produce PipeSpec v1 JSON only. "
                "Return exactly one JSON object and no markdown. "
                "Do not use legacy step/control_flow formats. "
                "Use only source-grounded facts from the provided canonical intent."
            ),
        },
        {"role": "user", "content": "\n\n".join(user_parts)},
    ]


def run_single_extraction(
    *,
    client: OpenAI,
    model_name: str,
    input_file: Path,
    raw_output: Path,
    raw_dir: Path,
    attempts: int,
    max_tokens: int,
    temperature: float,
) -> tuple[str, str]:
    canonical_intent = input_file.read_text(encoding="utf-8")
    prior_feedback: str | None = None
    last_doc: dict[str, Any] | None = None
    last_status = "generation_failed"
    last_notes = "No attempt executed."

    for attempt in range(1, attempts + 1):
        messages = build_messages(
            model_name=model_name,
            canonical_intent=canonical_intent,
            prior_feedback=prior_feedback,
        )
        response = client.chat.completions.create(
            model=model_name,
            messages=messages,
            temperature=temperature,
            max_tokens=max_tokens,
            response_format={"type": "json_object"},
        )
        try:
            response_payload = response.model_dump()
        except Exception:  # noqa: BLE001
            response_payload = {
                "id": getattr(response, "id", None),
                "model": getattr(response, "model", None),
                "usage": getattr(response, "usage", None),
            }
        (raw_dir / f"attempt_{attempt:02d}.response_envelope.json").write_text(
            json.dumps(response_payload, indent=2, default=str) + "\n",
            encoding="utf-8",
        )
        content = response.choices[0].message.content or ""
        (raw_dir / f"attempt_{attempt:02d}.response.txt").write_text(content, encoding="utf-8")
        finish_reason = None
        if response.choices:
            finish_reason = getattr(response.choices[0], "finish_reason", None)

        try:
            doc = extract_json_object(content)
            last_doc = doc
            candidate, normalized = _normalize_candidate(doc)
            validation = validate_dict(candidate, semantic_checks=True)
            error_lines = [
                f"{error.instance_path or '/'}: {error.message}"
                for error in validation.errors
            ]
            warning_lines = [
                f"{warning.instance_path or '/'}: {warning.message}"
                for warning in validation.warnings
            ]
            (raw_dir / f"attempt_{attempt:02d}.validation.json").write_text(
                json.dumps(
                    {
                        "ok": validation.ok,
                        "normalized_for_validation": normalized,
                        "errors": error_lines,
                        "warnings": warning_lines,
                    },
                    indent=2,
                )
                + "\n",
                encoding="utf-8",
            )

            if validation.ok:
                raw_output.write_text(
                    json.dumps(candidate, indent=2, sort_keys=True) + "\n",
                    encoding="utf-8",
                )
                usage = getattr(response, "usage", None)
                usage_summary = {}
                if usage is not None:
                    usage_summary = {
                        "prompt_tokens": getattr(usage, "prompt_tokens", None),
                        "completion_tokens": getattr(usage, "completion_tokens", None),
                        "total_tokens": getattr(usage, "total_tokens", None),
                    }
                return (
                    "generated",
                    json.dumps(
                        {
                            "attempt": attempt,
                            "validation": "ok",
                            "warnings": warning_lines,
                            "finish_reason": finish_reason,
                            "usage": usage_summary,
                        },
                        indent=2,
                    ),
                )

            prior_feedback = summarize_errors(doc, error_lines)
            last_status = "generated_candidate"
            last_notes = json.dumps(
                {
                    "attempt": attempt,
                    "normalized_for_validation": normalized,
                    "validation": "invalid",
                    "finish_reason": finish_reason,
                    "error_count": len(error_lines),
                    "first_errors": error_lines[:20],
                },
                indent=2,
            )
        except Exception as exc:  # noqa: BLE001
            prior_feedback = summarize_errors(None, [f"parse: {exc}"])
            last_status = "generation_failed"
            last_notes = json.dumps(
                {
                    "attempt": attempt,
                    "validation": "parse_failure",
                    "finish_reason": finish_reason,
                    "error": str(exc),
                    "content_length": len(content),
                },
                indent=2,
            )

    if last_doc is not None:
        raw_output.write_text(json.dumps(last_doc, indent=2, sort_keys=True) + "\n", encoding="utf-8")
    return last_status, last_notes


def main() -> None:
    args = parse_args()
    ensure_toolchain()
    load_local_env()
    pipelines = load_manifest()
    models = load_models()

    if args.pipeline_id:
        pipelines = [row for row in pipelines if row["pipeline_id"] == args.pipeline_id]
    if args.model_id:
        models = [row for row in models if row["id"] == args.model_id]

    if args.dry_run:
        print_json(
            {
                "pipeline_ids": [row["pipeline_id"] for row in pipelines],
                "model_ids": [row["id"] for row in models],
                "attempts": args.attempts,
                "max_tokens": args.max_tokens,
                "temperature": args.temperature,
            }
        )
        return

    client = load_model_client(api_key_env=args.api_key_env, base_url=args.base_url)
    new_rows: list[dict[str, str]] = []

    for pipeline in pipelines:
        input_file = ROOT / pipeline["canonical_intent_file"]
        if not input_file.exists():
            continue
        for model in models:
            out_dir = run_dir(pipeline["pipeline_id"], model["id"], args.run_id)
            raw_dir = out_dir / "raw"
            raw_dir.mkdir(parents=True, exist_ok=True)
            raw_output = raw_dir / "generated.pipespec.json"
            status, notes = run_single_extraction(
                client=client,
                model_name=model["model_name"],
                input_file=input_file,
                raw_output=raw_output,
                raw_dir=raw_dir,
                attempts=args.attempts,
                max_tokens=args.max_tokens,
                temperature=args.temperature,
            )
            new_rows.append(
                {
                    "pipeline_id": pipeline["pipeline_id"],
                    "model_id": model["id"],
                    "model_name": model["model_name"],
                    "run_id": args.run_id,
                    "input_file": str(input_file),
                    "raw_output_file": str(raw_output),
                    "validation_report_file": "",
                    "repaired_output_file": "",
                    "repaired_validation_report_file": "",
                    "opos_output_file": "",
                    "opos_compile_report_file": "",
                    "opos_validation_report_file": "",
                    "status": status,
                    "notes": notes,
                }
            )

    merged = merge_run_rows(load_run_matrix(), new_rows)
    write_run_matrix(merged)
    print(f"Recorded {len(new_rows)} extraction runs in {ROOT / 'manifests' / 'run_matrix.csv'}")


if __name__ == "__main__":
    main()
