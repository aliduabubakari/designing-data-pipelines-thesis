#!/usr/bin/env python3
"""Build and verify the frozen PipeSpec-to-OrchSpec migration archive."""

from __future__ import annotations

import argparse
import hashlib
import importlib.metadata
import json
import platform
import re
import subprocess
from collections import Counter
from dataclasses import asdict
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

from orchspec_validator import CompileOptions, compile_pipespec_to_orchspec, validate_orchspec
from pipespec_validator import validate_dict


EXPERIMENT_ROOT = Path(__file__).resolve().parents[1]
WORKSPACE_ROOT = EXPERIMENT_ROOT.parents[2]
SOURCE_DIR = EXPERIMENT_ROOT / "data" / "gold_annotations" / "pipespec"
HISTORICAL_DIR = EXPERIMENT_ROOT / "data" / "gold_annotations" / "opos"
DEFAULT_ARCHIVE_DIR = EXPERIMENT_ROOT / "results" / "representation_migration_20260716"


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser()
    parser.add_argument("--pipespec-repo", type=Path, required=True)
    parser.add_argument("--orchspec-repo", type=Path, required=True)
    parser.add_argument("--expected-pipespec-commit")
    parser.add_argument("--expected-orchspec-commit")
    parser.add_argument("--archive-dir", type=Path, default=DEFAULT_ARCHIVE_DIR)
    parser.add_argument(
        "--verify-existing",
        action="store_true",
        help="Regenerate in memory and verify the existing archive byte-for-byte.",
    )
    return parser.parse_args()


def run_git(repo: Path, *args: str) -> str:
    proc = subprocess.run(
        ["git", "-C", str(repo), *args],
        check=True,
        capture_output=True,
        text=True,
    )
    return proc.stdout.strip()


def repo_record(repo: Path, expected_commit: str | None) -> dict[str, Any]:
    commit = run_git(repo, "rev-parse", "HEAD")
    if expected_commit and commit != expected_commit:
        raise SystemExit(f"Expected {repo} at {expected_commit}, found {commit}")
    status = run_git(repo, "status", "--porcelain")
    if status:
        raise SystemExit(f"Repository must be clean before archiving: {repo}\n{status}")
    try:
        remote = run_git(repo, "remote", "get-url", "origin")
    except subprocess.CalledProcessError:
        remote = None
    return {
        "branch": run_git(repo, "branch", "--show-current"),
        "commit": commit,
        "clean": True,
        "remote": remote,
    }


def sha256_bytes(payload: bytes) -> str:
    return hashlib.sha256(payload).hexdigest()


def sha256_file(path: Path) -> str:
    return sha256_bytes(path.read_bytes())


def project_version(repo: Path) -> str:
    match = re.search(
        r'^version\s*=\s*["\']([^"\']+)["\']',
        (repo / "pyproject.toml").read_text(encoding="utf-8"),
        flags=re.MULTILINE,
    )
    if not match:
        raise SystemExit(f"Unable to read project version from {repo / 'pyproject.toml'}")
    return match.group(1)


def canonical_json_bytes(payload: Any) -> bytes:
    return (json.dumps(payload, indent=2, sort_keys=True) + "\n").encode("utf-8")


def canonical_id(raw: Any) -> str:
    text = str(raw or "").strip().lower()
    text = re.sub(r"[^a-z0-9_-]+", "_", text)
    text = re.sub(r"_+", "_", text).strip("_-")
    if not text:
        return "id"
    if not re.match(r"^[a-z0-9]", text):
        return f"id_{text}"
    return text


def canonical_id_map(raw_ids: list[str]) -> dict[str, str]:
    mapping: dict[str, str] = {}
    used: set[str] = set()
    for raw_id in raw_ids:
        base = canonical_id(raw_id)
        candidate = base
        suffix = 2
        while candidate in used:
            candidate = f"{base}_{suffix}"
            suffix += 1
        mapping[raw_id] = candidate
        used.add(candidate)
    return mapping


def issue_codes(items: list[Any]) -> Counter[str]:
    return Counter(getattr(item, "code", getattr(item, "rule_id", "UNKNOWN")) for item in items)


def relative(path: Path) -> str:
    try:
        return str(path.resolve().relative_to(WORKSPACE_ROOT.resolve()))
    except ValueError:
        return str(path.resolve())


def build_case(
    source_path: Path,
    historical_path: Path,
) -> tuple[dict[str, Any], dict[str, Any], bytes]:
    pipespec = json.loads(source_path.read_text(encoding="utf-8"))
    historical = json.loads(historical_path.read_text(encoding="utf-8"))

    pipespec_report = validate_dict(pipespec, semantic_checks=True)
    if not pipespec_report.ok:
        raise SystemExit(f"Current PipeSpec validation failed: {source_path}")

    orchspec = compile_pipespec_to_orchspec(
        pipespec,
        options=CompileOptions(strict=False, enforce_profile=True),
    )
    non_strict = validate_orchspec(orchspec, strict=False)
    strict = validate_orchspec(orchspec, strict=True)
    historical_current = validate_orchspec(historical, strict=False)

    raw_ids = [component["id"] for component in pipespec.get("components", [])]
    identifier_map = canonical_id_map(raw_ids)
    mapped_components = sorted(identifier_map.values())
    compiled_components = sorted(component["id"] for component in orchspec.get("components", []))
    mapped_edges = sorted(
        (identifier_map[edge["from"]], identifier_map[edge["to"]])
        for edge in pipespec.get("flow_structure", {}).get("edges", [])
    )
    compiled_edges = sorted(
        (edge["from"], edge["to"])
        for edge in orchspec.get("flow", {}).get("edges", [])
    )
    graph_exact = mapped_components == compiled_components and mapped_edges == compiled_edges

    output_bytes = canonical_json_bytes(orchspec)
    report = {
        "case_id": source_path.name,
        "source_pipespec": {
            "path": relative(source_path),
            "sha256": sha256_file(source_path),
            "validation": {
                "ok": pipespec_report.ok,
                "schema_version": pipespec_report.schema_version,
                "errors": [asdict(item) for item in pipespec_report.errors],
                "warnings": [asdict(item) for item in pipespec_report.warnings],
            },
        },
        "compiled_orchspec": {
            "sha256": sha256_bytes(output_bytes),
            "non_strict_validation": non_strict.to_dict(),
            "strict_validation": strict.to_dict(),
        },
        "graph_preservation": {
            "exact": graph_exact,
            "identifier_map": identifier_map,
            "mapped_component_ids": mapped_components,
            "compiled_component_ids": compiled_components,
            "mapped_edges": mapped_edges,
            "compiled_edges": compiled_edges,
        },
        "historical_opos_compatibility_probe": {
            "path": relative(historical_path),
            "sha256": sha256_file(historical_path),
            "current_validator_report": historical_current.to_dict(),
            "interpretation": (
                "Compatibility with the frozen current validator only; not a retroactive "
                "validity judgement under the historical implementation."
            ),
        },
    }
    return report, orchspec, output_bytes


def archive_files(args: argparse.Namespace) -> dict[Path, bytes]:
    pipespec_repo = args.pipespec_repo.resolve()
    orchspec_repo = args.orchspec_repo.resolve()
    pipespec_impl = repo_record(pipespec_repo, args.expected_pipespec_commit)
    orchspec_impl = repo_record(orchspec_repo, args.expected_orchspec_commit)

    source_paths = sorted(SOURCE_DIR.glob("*.json"))
    if len(source_paths) != 40:
        raise SystemExit(f"Expected 40 PipeSpec artifacts, found {len(source_paths)}")

    files: dict[Path, bytes] = {}
    cases: list[dict[str, Any]] = []
    summary = Counter()
    pipe_warning_codes: Counter[str] = Counter()
    current_warning_codes: Counter[str] = Counter()
    strict_error_codes: Counter[str] = Counter()
    historical_error_codes: Counter[str] = Counter()

    for source_path in source_paths:
        historical_path = HISTORICAL_DIR / source_path.name
        if not historical_path.exists():
            raise SystemExit(f"Missing historical OPOS counterpart: {historical_path}")
        report, orchspec, output_bytes = build_case(source_path, historical_path)
        report_bytes = canonical_json_bytes(report)
        cases.append(
            {
                "case_id": source_path.name,
                "source_pipespec_sha256": report["source_pipespec"]["sha256"],
                "historical_opos_sha256": report["historical_opos_compatibility_probe"]["sha256"],
                "current_orchspec_sha256": report["compiled_orchspec"]["sha256"],
                "report": f"reports/{source_path.name}",
                "report_sha256": sha256_bytes(report_bytes),
                "current_orchspec": f"orchspec_current/{source_path.name}",
                "graph_exact": report["graph_preservation"]["exact"],
            }
        )
        files[Path("orchspec_current") / source_path.name] = output_bytes
        files[Path("reports") / source_path.name] = report_bytes

        pipe_validation = report["source_pipespec"]["validation"]
        non_strict = report["compiled_orchspec"]["non_strict_validation"]
        strict = report["compiled_orchspec"]["strict_validation"]
        historical = report["historical_opos_compatibility_probe"]["current_validator_report"]
        summary["pipespec_valid"] += bool(pipe_validation["ok"])
        summary["compiled"] += 1
        summary["current_non_strict_valid"] += bool(non_strict["summary"]["valid"])
        summary["current_strict_valid"] += bool(strict["summary"]["valid"])
        summary["graph_exact"] += bool(report["graph_preservation"]["exact"])
        summary["historical_current_profile_valid"] += bool(historical["summary"]["valid"])
        summary["pipespec_errors"] += len(pipe_validation["errors"])
        summary["pipespec_warnings"] += len(pipe_validation["warnings"])
        summary["current_non_strict_errors"] += non_strict["summary"]["error_count"]
        summary["current_non_strict_warnings"] += non_strict["summary"]["warning_count"]
        summary["current_strict_errors"] += strict["summary"]["error_count"]
        summary["historical_current_profile_errors"] += historical["summary"]["error_count"]
        pipe_warning_codes.update(item.get("details", {}).get("rule_id", "UNKNOWN") for item in pipe_validation["warnings"])
        current_warning_codes.update(item["code"] for item in non_strict["warnings"])
        strict_error_codes.update(item["code"] for item in strict["errors"])
        historical_error_codes.update(item["code"] for item in historical["errors"])

    frozen_files = {
        "pipespec_schema": pipespec_repo / "schema" / "pipespec_schema_v1.json",
        "pipespec_bundled_schema": pipespec_repo / "src" / "pipespec_validator" / "data" / "pipespec_schema_v1.json",
        "orchspec_schema": orchspec_repo / "spec" / "orchspec_schema_v1.json",
        "orchspec_compiler_input_profile": orchspec_repo / "spec" / "pipespec_profile_v1.json",
        "orchspec_mapping_spec": orchspec_repo / "spec" / "mappings" / "pipespec_to_orchspec_v1.json",
    }
    summary_payload = {
        "archive_id": args.archive_dir.name,
        "case_count": len(source_paths),
        "counts": dict(summary),
        "pipespec_warning_codes": dict(sorted(pipe_warning_codes.items())),
        "current_orchspec_warning_codes": dict(sorted(current_warning_codes.items())),
        "current_orchspec_strict_error_codes": dict(sorted(strict_error_codes.items())),
        "historical_current_profile_error_codes": dict(sorted(historical_error_codes.items())),
    }
    manifest = {
        "archive_id": args.archive_dir.name,
        "created_at_utc": datetime.now(timezone.utc).isoformat(),
        "purpose": (
            "Frozen current-implementation compatibility and deterministic migration assessment; "
            "historical OPOS artifacts remain unchanged."
        ),
        "implementations": {
            "pipespec": pipespec_impl,
            "orchspec": orchspec_impl,
        },
        "environment": {
            "python": platform.python_version(),
            "jsonschema": importlib.metadata.version("jsonschema"),
            "pipespec_validator": project_version(pipespec_repo),
            "orchspec": project_version(orchspec_repo),
        },
        "frozen_contract_files": {
            name: {"path": relative(path), "sha256": sha256_file(path)}
            for name, path in frozen_files.items()
        },
        "policies": {
            "pipespec_semantic_checks": True,
            "compiler_options": {"strict": False, "enforce_profile": True},
            "orchspec_validation": ["non_strict", "strict"],
            "canonical_serialization": "UTF-8 JSON, sorted keys, two-space indentation, trailing newline",
        },
        "source_directories": {
            "accepted_pipespec": relative(SOURCE_DIR),
            "historical_opos": relative(HISTORICAL_DIR),
        },
        "summary": summary_payload,
        "cases": cases,
    }
    readme = f"""# Frozen representation migration archive

Archive: `{args.archive_dir.name}`

This directory contains a deterministic current OrchSpec compilation for each of the 40 accepted
PipeSpec artifacts, one evidence report per case, a summary, and a manifest with implementation
commits and SHA-256 hashes. The preserved historical OPOS directory was read only and was not
overwritten.

Frozen implementation commits:

- PipeSpec: `{pipespec_impl['commit']}`
- OrchSpec: `{orchspec_impl['commit']}`

Rebuild from the workspace root with the frozen repositories checked out and clean:

```bash
PYTHONPATH={orchspec_repo / 'src'}:{pipespec_repo / 'src'} \\
  python3 {Path(__file__).resolve()} \\
  --pipespec-repo {pipespec_repo} \\
  --orchspec-repo {orchspec_repo} \\
  --expected-pipespec-commit {pipespec_impl['commit']} \\
  --expected-orchspec-commit {orchspec_impl['commit']} \\
  --archive-dir {args.archive_dir.resolve()} \\
  --verify-existing
```

See `manifest.json` for case-level hashes and `summary.json` for aggregate results.
"""
    files[Path("summary.json")] = canonical_json_bytes(summary_payload)
    files[Path("manifest.json")] = canonical_json_bytes(manifest)
    files[Path("README.md")] = readme.encode("utf-8")
    return files


def main() -> None:
    args = parse_args()
    archive_dir = args.archive_dir.resolve()
    files = archive_files(args)

    if args.verify_existing:
        failures: list[str] = []
        for relative_path, expected in files.items():
            existing_path = archive_dir / relative_path
            if relative_path == Path("manifest.json"):
                # The generation timestamp is intentionally archival rather than deterministic.
                expected_payload = json.loads(expected)
                existing_payload = json.loads(existing_path.read_bytes()) if existing_path.exists() else {}
                expected_payload["created_at_utc"] = existing_payload.get("created_at_utc")
                expected = canonical_json_bytes(expected_payload)
            if not existing_path.exists() or existing_path.read_bytes() != expected:
                failures.append(str(relative_path))
        if failures:
            raise SystemExit("Archive verification failed for: " + ", ".join(failures))
        print(f"Verified {len(files)} archived files in {archive_dir}")
        return

    if archive_dir.exists() and any(archive_dir.iterdir()):
        raise SystemExit(f"Refusing to overwrite non-empty archive directory: {archive_dir}")
    for relative_path, payload in files.items():
        output_path = archive_dir / relative_path
        output_path.parent.mkdir(parents=True, exist_ok=True)
        output_path.write_bytes(payload)
    print(f"Wrote {len(files)} archived files to {archive_dir}")


if __name__ == "__main__":
    main()
