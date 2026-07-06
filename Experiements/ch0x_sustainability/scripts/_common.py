#!/usr/bin/env python3
"""
Shared utilities for the Ch0x Sustainability Experiment.

Paths are relative to this workspace (ch0x_sustainability/).
References the Ch10 experiment for existing generation records and artifacts.
"""
from __future__ import annotations

import csv
import json
import os
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Iterable


# ── Workspace roots ──────────────────────────────────────────────────────────
WORKSPACE_ROOT = Path(__file__).resolve().parents[1]          # ch0x_sustainability/
THESIS_ROOT = WORKSPACE_ROOT.parents[1]                        # Plan for thesis/
EXPERIMENTS_ROOT = THESIS_ROOT / "Experiements"
CH10_ROOT = EXPERIMENTS_ROOT / "ch10_code_generation_experiment"
CH10_RESULTS = CH10_ROOT / "results" / "screening01"

# PISCES source checkout (used to ensure PYTHONPATH includes it)
USER_ROOT = THESIS_ROOT.parents[1]
PISCES_ROOT = USER_ROOT / "PISCES"

# ── Output paths (this experiment) ──────────────────────────────────────────
RESULTS_ROOT = WORKSPACE_ROOT / "results" / "screening01"
PISCES_REPORTS_DIR = RESULTS_ROOT / "pisces_reports"
PISCES_RECORDS_DIR = RESULTS_ROOT / "records" / "pisces"
ANALYSIS_DIR = RESULTS_ROOT / "analysis"


# ── JSON helpers ─────────────────────────────────────────────────────────────
def read_json(path: Path) -> Any:
    return json.loads(path.read_text(encoding="utf-8"))


def write_json(path: Path, data: Any) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(json.dumps(data, indent=2, ensure_ascii=False), encoding="utf-8")


def read_json_if_exists(path: Path) -> Any | None:
    if not path.exists():
        return None
    return read_json(path)


# ── CSV helpers ──────────────────────────────────────────────────────────────
def read_csv_rows(path: Path) -> list[dict[str, str]]:
    with path.open("r", encoding="utf-8", newline="") as handle:
        return list(csv.DictReader(handle))


def write_csv_rows(path: Path, rows: Iterable[dict[str, Any]], fieldnames: list[str]) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    with path.open("w", encoding="utf-8", newline="") as handle:
        writer = csv.DictWriter(handle, fieldnames=fieldnames)
        writer.writeheader()
        for row in rows:
            writer.writerow({k: row.get(k, "") for k in fieldnames})


# ── Helpers ──────────────────────────────────────────────────────────────────
def ensure_dir(path: Path) -> Path:
    path.mkdir(parents=True, exist_ok=True)
    return path


def utc_now_iso() -> str:
    return datetime.now(timezone.utc).isoformat()


def slugify(value: str, *, fallback: str = "unknown") -> str:
    import re
    text = re.sub(r"[^A-Za-z0-9._-]+", "_", str(value or "").strip())
    text = text.strip("._-")
    return text or fallback


def env_int(name: str, default: int) -> int:
    raw = os.environ.get(name)
    if raw is None or not raw.strip():
        return default
    return int(raw)


def env_float(name: str, default: float) -> float:
    raw = os.environ.get(name)
    if raw is None or not raw.strip():
        return default
    return float(raw)


def truthy(value: Any) -> bool:
    if isinstance(value, bool):
        return value
    if value is None:
        return False
    return str(value).strip().lower() in {"1", "true", "yes", "y"}


# ── Generation record loading ────────────────────────────────────────────────

def load_generation_records() -> list[dict[str, Any]]:
    """
    Load all generation records from the Ch10 screening01 run.
    Walks both records/direct/ and records/mediated/ directories.
    """
    records: list[dict[str, Any]] = []
    records_root = CH10_RESULTS / "records"

    for kind in ("direct", "mediated"):
        kind_dir = records_root / kind
        if not kind_dir.is_dir():
            continue
        for path in sorted(kind_dir.glob("*.json")):
            payload = read_json_if_exists(path)
            if isinstance(payload, dict):
                # Normalize keys to strings
                record = {str(k): v for k, v in payload.items()}
                records.append(record)

    return records


def load_evaluation_records() -> list[dict[str, Any]]:
    """
    Load all orcheval evaluation records from Ch10 screening01.
    """
    records: list[dict[str, Any]] = []
    eval_dir = CH10_RESULTS / "records" / "evaluation"
    if not eval_dir.is_dir():
        return records
    for path in sorted(eval_dir.glob("*.json")):
        payload = read_json_if_exists(path)
        if isinstance(payload, dict):
            records.append({str(k): v for k, v in payload.items()})
    return records


def find_generated_artifacts(
    status_filter: set[str] | None = None,
) -> list[dict[str, Any]]:
    """
    Find all generated artifacts from Ch10 that are ready for PISCES evaluation.

    Returns a list of dicts with keys:
        experiment_id, route_family, target, target_version, method_id,
        model_id, pipeline_id, replicate, artifact_file, generation_metadata_file
    """
    if status_filter is None:
        status_filter = {"generated"}

    all_records = load_generation_records()
    artifacts: list[dict[str, Any]] = []

    for rec in all_records:
        status = str(rec.get("status", ""))
        if status not in status_filter:
            continue

        artifact_path = Path(str(rec.get("artifact_file", "")))
        if not artifact_path.exists():
            continue

        metadata_path = Path(str(rec.get("metadata_file", "")))
        generation_metadata = {}
        if metadata_path.exists():
            generation_metadata = read_json_if_exists(metadata_path) or {}

        artifacts.append({
            "experiment_id": str(rec.get("experiment_id", "")),
            "route_family": str(rec.get("route_family", "")),
            "target": str(rec.get("target", "")),
            "target_version": str(rec.get("target_version", "")),
            "method_id": str(rec.get("method_id", "")),
            "model_id": str(rec.get("model_id", "")),
            "pipeline_id": str(rec.get("pipeline_id", "")),
            "replicate": str(rec.get("replicate", "1")),
            "artifact_file": str(artifact_path),
            "generation_metadata_file": str(metadata_path),
            "generation_duration_s": rec.get("duration_s", 0),
            "generation_status": status,
            "generated_at": str(rec.get("finished_at", "")),
            "generation_metadata": generation_metadata,
        })

    return artifacts


def load_pisces_record(experiment_id: str) -> dict[str, Any] | None:
    """Load a previously-written PISCES evaluation record."""
    return read_json_if_exists(PISCES_RECORDS_DIR / f"{experiment_id}.json")


def write_pisces_record(experiment_id: str, record: dict[str, Any]) -> None:
    """Write a PISCES evaluation status record."""
    write_json(PISCES_RECORDS_DIR / f"{experiment_id}.json", record)


def pisces_report_path(route_family: str, experiment_id: str) -> Path:
    """Return the path where a PISCES report should be stored."""
    return PISCES_REPORTS_DIR / route_family / f"{experiment_id}.json"


# ── Environment ──────────────────────────────────────────────────────────────

def load_env_file(env_path: Path | None = None, *, override: bool = False) -> Path | None:
    candidate = env_path or (WORKSPACE_ROOT / ".env")
    if not candidate.exists():
        return None
    for raw_line in candidate.read_text(encoding="utf-8").splitlines():
        line = raw_line.strip()
        if not line or line.startswith("#") or "=" not in line:
            continue
        key, value = line.split("=", 1)
        key = key.strip()
        value = value.strip()
        if (
            (value.startswith('"') and value.endswith('"'))
            or (value.startswith("'") and value.endswith("'"))
        ):
            value = value[1:-1]
        if override or key not in os.environ:
            os.environ[key] = value
    return candidate
