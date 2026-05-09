#!/usr/bin/env python3
from __future__ import annotations

import csv
import json
import os
import re
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Iterable


WORKSPACE_ROOT = Path(__file__).resolve().parents[1]
THESIS_ROOT = WORKSPACE_ROOT.parents[1]
CH06_ROOT = THESIS_ROOT / "Experiements" / "ch06_representation_experiment"
PIPELINE_MANIFEST = CH06_ROOT / "manifests" / "pipeline_manifest.csv"
USER_ROOT = THESIS_ROOT.parents[1]
SPECMATTERS_ROOT = USER_ROOT / "spec-matters"
PIPELINE_CODEGEN_ROOT = USER_ROOT / "pipeline-codegen"
ORCHEVAL_ROOT = USER_ROOT / "orcheval"
RESULTS_ROOT = WORKSPACE_ROOT / "results"
MANIFESTS_ROOT = WORKSPACE_ROOT / "manifests"


def read_json(path: Path) -> Any:
    return json.loads(path.read_text(encoding="utf-8"))


def write_json(path: Path, data: Any) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(json.dumps(data, indent=2, ensure_ascii=True), encoding="utf-8")


def write_text(path: Path, data: str) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(data, encoding="utf-8")


def read_csv_rows(path: Path) -> list[dict[str, str]]:
    with path.open("r", encoding="utf-8", newline="") as handle:
        return list(csv.DictReader(handle))


def write_csv_rows(path: Path, rows: Iterable[dict[str, Any]], fieldnames: list[str]) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    with path.open("w", encoding="utf-8", newline="") as handle:
        writer = csv.DictWriter(handle, fieldnames=fieldnames)
        writer.writeheader()
        for row in rows:
            writer.writerow(row)


def load_pipeline_rows() -> list[dict[str, str]]:
    return read_csv_rows(PIPELINE_MANIFEST)


def canonical_path(raw_path: str | None) -> str:
    if not raw_path:
        return ""
    return str((CH06_ROOT / raw_path).resolve())


def ensure_dir(path: Path) -> Path:
    path.mkdir(parents=True, exist_ok=True)
    return path


def utc_now_iso() -> str:
    return datetime.now(timezone.utc).isoformat()


def slugify(value: str, *, fallback: str = "unknown") -> str:
    text = re.sub(r"[^A-Za-z0-9._-]+", "_", str(value or "").strip())
    text = text.strip("._-")
    return text or fallback


def resolve_matrix_file(phase: str, run_id: str) -> Path:
    return MANIFESTS_ROOT / f"{run_id}_{phase}_matrix.csv"


def read_json_if_exists(path: Path) -> Any | None:
    if not path.exists():
        return None
    return read_json(path)


def safe_json_loads(text: str) -> Any | None:
    try:
        return json.loads(text)
    except json.JSONDecodeError:
        return None


def coerce_text(value: Any) -> str:
    if value is None:
        return ""
    if isinstance(value, bytes):
        return value.decode("utf-8", errors="replace")
    return str(value)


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
