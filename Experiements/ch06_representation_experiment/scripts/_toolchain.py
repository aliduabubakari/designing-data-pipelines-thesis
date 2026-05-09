#!/usr/bin/env python3
"""Shared helpers for the Chapter 6 experiment toolchain."""

from __future__ import annotations

import csv
import json
import os
import subprocess
import sys
from pathlib import Path
from typing import Any


ROOT = Path(__file__).resolve().parents[1]
VENV_DIR = ROOT / ".venv"
BIN_DIR = VENV_DIR / "bin"
VENV_PYTHON = BIN_DIR / "python"
PIPELINE_MANIFEST = ROOT / "manifests" / "pipeline_manifest.csv"
RUN_MATRIX = ROOT / "manifests" / "run_matrix.csv"
MODELS_CONFIG = ROOT / "configs" / "models.yaml"
STUDY_CONFIG = ROOT / "configs" / "study_design.yaml"
DOTENV_FILE = ROOT / ".env"


def require_yaml() -> Any:
    try:
        import yaml  # type: ignore
    except ModuleNotFoundError as exc:
        raise SystemExit(
            "PyYAML is required. Activate the experiment virtualenv first:\n"
            f"  source '{VENV_DIR}/bin/activate'"
        ) from exc
    return yaml


def load_yaml(path: Path) -> dict[str, Any]:
    yaml = require_yaml()
    return yaml.safe_load(path.read_text(encoding="utf-8"))


def load_models() -> list[dict[str, Any]]:
    config = load_yaml(MODELS_CONFIG)
    return [model for model in config.get("models", []) if model.get("enabled", True)]


def load_study_config() -> dict[str, Any]:
    return load_yaml(STUDY_CONFIG)


def load_local_env(dotenv_path: Path | None = None) -> None:
    path = dotenv_path or DOTENV_FILE
    if not path.exists():
        return

    for raw_line in path.read_text(encoding="utf-8").splitlines():
        line = raw_line.strip()
        if not line or line.startswith("#") or "=" not in line:
            continue
        key, value = line.split("=", 1)
        key = key.strip()
        value = value.strip()
        if not key:
            continue
        if value and value[0] == value[-1] and value[0] in {"'", '"'}:
            value = value[1:-1]
        if key not in os.environ:
            os.environ[key] = value


def load_manifest() -> list[dict[str, str]]:
    with PIPELINE_MANIFEST.open(newline="", encoding="utf-8") as handle:
        return list(csv.DictReader(handle))


def load_run_matrix() -> list[dict[str, str]]:
    if not RUN_MATRIX.exists():
        return []
    with RUN_MATRIX.open(newline="", encoding="utf-8") as handle:
        return list(csv.DictReader(handle))


def write_run_matrix(rows: list[dict[str, str]]) -> None:
    fieldnames = [
        "pipeline_id",
        "model_id",
        "model_name",
        "run_id",
        "input_file",
        "raw_output_file",
        "validation_report_file",
        "repaired_output_file",
        "repaired_validation_report_file",
        "opos_output_file",
        "opos_compile_report_file",
        "opos_validation_report_file",
        "status",
        "notes",
    ]
    RUN_MATRIX.parent.mkdir(parents=True, exist_ok=True)
    with RUN_MATRIX.open("w", newline="", encoding="utf-8") as handle:
        writer = csv.DictWriter(handle, fieldnames=fieldnames)
        writer.writeheader()
        writer.writerows(rows)


def merge_run_rows(existing: list[dict[str, str]], new_rows: list[dict[str, str]]) -> list[dict[str, str]]:
    by_key = {
        (row["pipeline_id"], row["model_id"], row["run_id"]): row
        for row in existing
    }
    for row in new_rows:
        by_key[(row["pipeline_id"], row["model_id"], row["run_id"])] = row
    return [by_key[key] for key in sorted(by_key)]


def slugify_path_component(value: str) -> str:
    return value.replace("/", "__")


def run_dir(pipeline_id: str, model_id: str, run_id: str) -> Path:
    return ROOT / "results" / slugify_path_component(pipeline_id) / model_id / run_id


def ensure_toolchain() -> None:
    missing = [path for path in (VENV_DIR, BIN_DIR, VENV_PYTHON) if not path.exists()]
    if missing:
        raise SystemExit(
            "Experiment toolchain is not bootstrapped yet.\n"
            f"Missing: {', '.join(str(path) for path in missing)}\n"
            f"Run: bash '{ROOT}/scripts/00_setup_toolchain.sh'"
        )


def command_path(name: str) -> Path:
    ensure_toolchain()
    path = BIN_DIR / name
    if not path.exists():
        raise SystemExit(f"Required tool not found in virtualenv: {path}")
    return path


def run_command(
    argv: list[str | Path],
    *,
    cwd: Path | None = None,
    capture_output: bool = False,
) -> subprocess.CompletedProcess[str]:
    ensure_toolchain()
    text_argv = [str(arg) for arg in argv]
    return subprocess.run(
        text_argv,
        cwd=str(cwd or ROOT),
        text=True,
        capture_output=capture_output,
        check=False,
    )


def read_json(path: Path) -> dict[str, Any]:
    return json.loads(path.read_text(encoding="utf-8"))


def write_json(path: Path, payload: dict[str, Any]) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(json.dumps(payload, indent=2, sort_keys=True) + "\n", encoding="utf-8")


def get_manifest_row(pipeline_id: str) -> dict[str, str]:
    for row in load_manifest():
        if row["pipeline_id"] == pipeline_id:
            return row
    raise KeyError(f"Unknown pipeline_id: {pipeline_id}")


def print_json(data: dict[str, Any]) -> None:
    json.dump(data, sys.stdout, indent=2, sort_keys=True)
    sys.stdout.write("\n")
