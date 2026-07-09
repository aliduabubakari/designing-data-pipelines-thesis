#!/usr/bin/env python3
"""
Representation-harnessed agentic repair runner.

This runner uses failed Chapter 10 OPOS-mediated artifacts as the source population
and evaluates whether increasingly structured harness context helps an agent repair
them. The main conditions are:

  C0_ERROR_ONLY            failed code + evaluator report
  C1_ORCHSPEC             C0 + gold OrchSpec
  C2_PIPESPEC_ORCHSPEC    C1 + gold PipeSpec
  C3_FULL_HARNESS         C2 + failure playbook + preservation checklist

PISCES is intentionally excluded from the main study.
"""
from __future__ import annotations

import argparse
import csv
import difflib
import hashlib
import json
import os
import re
import shutil
import subprocess
import sys
import time
from datetime import datetime, timezone
from pathlib import Path
from typing import Any


WORKSPACE_ROOT = Path(__file__).resolve().parents[1]
CONFIGS_DIR = WORKSPACE_ROOT / "configs"
RESULTS_DIR = WORKSPACE_ROOT / "results" / "harness_repair"
POPULATION_DIR = RESULTS_DIR / "population"
RECORDS_DIR = RESULTS_DIR / "records"
ARTIFACTS_DIR = RESULTS_DIR / "artifacts"
AGGREGATES_DIR = RESULTS_DIR / "aggregates"


def ensure_dir(path: Path) -> Path:
    path.mkdir(parents=True, exist_ok=True)
    return path


def utc_now_iso() -> str:
    return datetime.now(timezone.utc).isoformat()


def read_json(path: Path) -> Any:
    return json.loads(path.read_text(encoding="utf-8"))


def write_json(path: Path, data: Any) -> None:
    ensure_dir(path.parent)
    path.write_text(json.dumps(data, indent=2, ensure_ascii=False), encoding="utf-8")


def write_jsonl(path: Path, rows: list[dict[str, Any]]) -> None:
    ensure_dir(path.parent)
    with path.open("w", encoding="utf-8") as f:
        for row in rows:
            f.write(json.dumps(row, ensure_ascii=False) + "\n")


def read_text(path: Path, max_chars: int | None = None) -> str:
    text = path.read_text(encoding="utf-8", errors="replace")
    if max_chars is not None and len(text) > max_chars:
        return text[:max_chars] + "\n\n[TRUNCATED]"
    return text


def write_text(path: Path, text: str) -> None:
    ensure_dir(path.parent)
    path.write_text(text, encoding="utf-8")


def run_cmd(
    cmd: list[str],
    *,
    cwd: Path | None = None,
    timeout_s: int = 300,
    input_text: str | None = None,
) -> subprocess.CompletedProcess:
    return subprocess.run(
        cmd,
        cwd=str(cwd) if cwd else None,
        input=input_text,
        capture_output=True,
        text=True,
        check=False,
        timeout=timeout_s,
        env=os.environ.copy(),
    )


def sanitize_id(value: str) -> str:
    return re.sub(r"[^A-Za-z0-9_.-]+", "_", value).strip("_")


def estimate_tokens(text: str) -> int:
    # Coarse approximation for comparative burden. Provider logs should replace this
    # where exact token accounting is available.
    return max(1, round(len(text) / 4))


def sha256_text(text: str) -> str:
    return hashlib.sha256(text.encode("utf-8", errors="replace")).hexdigest()


def file_stats(path: Path | None) -> dict[str, Any]:
    if not path or not path.exists():
        return {"bytes": 0, "lines": 0, "sha256": ""}
    text = read_text(path)
    return {
        "bytes": path.stat().st_size,
        "lines": len(text.splitlines()),
        "sha256": sha256_text(text),
    }


def changed_line_count(before: str, after: str) -> int:
    before_lines = before.splitlines()
    after_lines = after.splitlines()
    matcher = difflib.SequenceMatcher(a=before_lines, b=after_lines)
    changed = 0
    for tag, i1, i2, j1, j2 in matcher.get_opcodes():
        if tag != "equal":
            changed += max(i2 - i1, j2 - j1)
    return changed


def extract_code(text: str) -> str | None:
    blocks = re.findall(r"```(?:python|py)?\s*\n(.*?)```", text, flags=re.DOTALL | re.IGNORECASE)
    if blocks:
        return blocks[0].strip() + "\n"
    stripped = text.strip()
    code_markers = ("import ", "from ", "def ", "@dag", "@task", "@flow", "@op", "@job", "with DAG")
    if any(marker in stripped for marker in code_markers):
        return stripped + "\n"
    return None


def compact_json(data: Any, max_chars: int = 12000) -> str:
    text = json.dumps(data, indent=2, ensure_ascii=False)
    if len(text) > max_chars:
        return text[:max_chars] + "\n\n[TRUNCATED]"
    return text


def nested_get(data: dict[str, Any], path: list[str], default: Any = None) -> Any:
    cur: Any = data
    for key in path:
        if not isinstance(cur, dict) or key not in cur:
            return default
        cur = cur[key]
    return cur


def extract_issue_counts(eval_payload: dict[str, Any]) -> dict[str, int]:
    summary = nested_get(eval_payload, ["static_analysis", "issue_summary"], {}) or {}
    return {
        "source_issue_count": int(summary.get("total", 0) or 0),
        "source_critical_issue_count": int(summary.get("critical", 0) or 0),
        "source_major_issue_count": int(summary.get("major", 0) or 0),
        "source_minor_issue_count": int(summary.get("minor", 0) or 0),
    }


def extract_failure(eval_payload: dict[str, Any]) -> dict[str, str]:
    smoke_error = nested_get(eval_payload, ["import_smoke", "error"], {}) or {}
    if smoke_error:
        return {
            "family": str(smoke_error.get("error_type") or "ImportSmokeError"),
            "stage": str(smoke_error.get("stage") or "import_smoke"),
            "message": str(smoke_error.get("message") or smoke_error.get("traceback") or "")[:4000],
        }

    static_error = nested_get(eval_payload, ["static_analysis", "metadata", "error"], "")
    if static_error:
        family = "PyCompileError" if "Syntax error" in str(static_error) else "StaticAnalysisError"
        return {"family": family, "stage": "static_analysis", "message": str(static_error)[:4000]}

    events = eval_payload.get("error_events") or []
    if events:
        event = events[0]
        return {
            "family": str(event.get("error_type") or event.get("type") or "EvaluatorError"),
            "stage": str(event.get("stage") or "orcheval"),
            "message": str(event.get("message") or event)[:4000],
        }

    platform = eval_payload.get("platform_compliance") or {}
    issues = platform.get("issues") if isinstance(platform, dict) else None
    if issues:
        first = issues[0]
        return {
            "family": str(first.get("category") or "PlatformComplianceError"),
            "stage": "platform_compliance",
            "message": str(first.get("message") or first)[:4000],
        }

    return {"family": "UnknownFailure", "stage": "unknown", "message": ""}


def failure_signature(failure: dict[str, str]) -> str:
    raw = f"{failure.get('family')}|{failure.get('stage')}|{failure.get('message', '')[:500]}"
    return hashlib.sha1(raw.encode("utf-8", errors="replace")).hexdigest()


def find_gold_file(root: Path, pipeline_id: str) -> Path | None:
    direct = root / f"{pipeline_id}.json"
    if direct.exists():
        return direct
    stripped = pipeline_id[:-3] if pipeline_id.endswith(".py") else pipeline_id
    alt = root / f"{stripped}.json"
    if alt.exists():
        return alt
    matches = list(root.glob(f"{pipeline_id}*.json")) + list(root.glob(f"{stripped}*.json"))
    return matches[0] if matches else None


def load_config() -> dict[str, Any]:
    return read_json(CONFIGS_DIR / "experiment_matrix.json")


def load_study_design() -> dict[str, Any]:
    return read_json(CONFIGS_DIR / "study_design.json")


def build_population(
    *,
    targets: set[str] | None = None,
    families: set[str] | None = None,
    limit: int | None = None,
    require_orchspec: bool = True,
) -> list[dict[str, Any]]:
    config = load_config()
    study = load_study_design()
    source_root = Path(study["source"]["ch10_core01_root"])
    record_glob = study["source"]["evaluation_records_glob"]
    pipespec_root = Path(study["gold_representations"]["pipespec_root"])
    orchspec_root = Path(study["gold_representations"]["orchspec_root"])
    selection = config["selection"]

    rows: list[dict[str, Any]] = []
    for record_path in sorted(source_root.glob(record_glob)):
        record = read_json(record_path)
        if record.get("route_family") != selection["source_route_family"]:
            continue
        if record.get("method_id") != selection["source_method_id"]:
            continue
        if record.get("status") != selection["status"]:
            continue
        if bool(record.get("passed_executable")) is not selection["passed_executable"]:
            continue
        if targets and record.get("target") not in targets:
            continue

        artifact_path = Path(str(record.get("artifact_file", "")))
        evaluation_path = Path(str(record.get("evaluation_file", "")))
        if selection.get("require_artifact") and not artifact_path.exists():
            continue
        if selection.get("require_evaluation_report") and not evaluation_path.exists():
            continue

        eval_payload = read_json(evaluation_path)
        failure = extract_failure(eval_payload)
        if families and failure["family"] not in families:
            continue

        pipeline_id = str(record["pipeline_id"])
        pipespec_path = find_gold_file(pipespec_root, pipeline_id)
        orchspec_path = find_gold_file(orchspec_root, pipeline_id)
        if require_orchspec and not orchspec_path:
            continue

        artifact_stat = file_stats(artifact_path)
        issue_counts = extract_issue_counts(eval_payload)
        case_id = sanitize_id(str(record["experiment_id"]))
        rows.append(
            {
                "case_id": case_id,
                "source_record_path": str(record_path),
                "source_experiment_id": record.get("experiment_id"),
                "source_run_id": record.get("run_id"),
                "phase": record.get("phase"),
                "target": record.get("target"),
                "target_version": record.get("target_version"),
                "method_id": record.get("method_id"),
                "route_family": record.get("route_family"),
                "model_id": record.get("model_id"),
                "pipeline_id": pipeline_id,
                "replicate": record.get("replicate"),
                "source_artifact_path": str(artifact_path),
                "source_evaluation_path": str(evaluation_path),
                "pipespec_path": str(pipespec_path) if pipespec_path else "",
                "orchspec_path": str(orchspec_path) if orchspec_path else "",
                "source_passed_executable": bool(record.get("passed_executable")),
                "source_combined_score": float(record.get("combined_score") or 0.0),
                "source_static_score": float(record.get("static_score") or 0.0),
                "source_compliance_score": float(record.get("compliance_score") or 0.0),
                "source_failure_family": failure["family"],
                "source_failure_stage": failure["stage"],
                "source_failure_message": failure["message"],
                "source_failure_signature": failure_signature(failure),
                "source_artifact_bytes": artifact_stat["bytes"],
                "source_artifact_lines": artifact_stat["lines"],
                "source_artifact_sha256": artifact_stat["sha256"],
                "pipespec_available": bool(pipespec_path),
                "orchspec_available": bool(orchspec_path),
                "pipespec_bytes": file_stats(pipespec_path)["bytes"] if pipespec_path else 0,
                "orchspec_bytes": file_stats(orchspec_path)["bytes"] if orchspec_path else 0,
                **issue_counts,
            }
        )
        if limit and len(rows) >= limit:
            break

    return rows


def syntax_check(path: Path) -> dict[str, Any]:
    proc = run_cmd([sys.executable, "-m", "py_compile", str(path)], timeout_s=30)
    return {
        "syntax_valid": proc.returncode == 0,
        "syntax_returncode": proc.returncode,
        "syntax_error": (proc.stderr or proc.stdout or "").strip()[:4000],
    }


def evaluate_orcheval(path: Path, target: str, target_version: str, timeout_s: int) -> dict[str, Any]:
    cmd = [
        sys.executable,
        "-m",
        "orcheval.unified_evaluator",
        str(path),
        "--orchestrator",
        target,
        "--orchestrator-version",
        str(target_version),
        "--knowledge-pack-mode",
        "legacy",
        "--stdout",
    ]
    started = time.time()
    try:
        proc = run_cmd(cmd, timeout_s=timeout_s)
        duration_s = round(time.time() - started, 4)
    except subprocess.TimeoutExpired as exc:
        return {
            "eval_timed_out": True,
            "eval_duration_s": round(time.time() - started, 4),
            "eval_returncode": 124,
            "eval_stdout": exc.stdout or "",
            "eval_stderr": (exc.stderr or "") + f"\nTimeout after {timeout_s}s",
            "eval_payload": {},
        }

    payload: dict[str, Any] = {}
    if proc.stdout.strip():
        try:
            payload = json.loads(proc.stdout)
        except json.JSONDecodeError:
            payload = {}
    return {
        "eval_timed_out": False,
        "eval_duration_s": duration_s,
        "eval_returncode": proc.returncode,
        "eval_stdout": proc.stdout,
        "eval_stderr": proc.stderr,
        "eval_payload": payload,
    }


def summarize_eval(eval_payload: dict[str, Any]) -> dict[str, Any]:
    summary = eval_payload.get("summary") or {}
    failure = extract_failure(eval_payload) if eval_payload else {
        "family": "EvaluationFailed",
        "stage": "orcheval",
        "message": "",
    }
    return {
        "eval_passed_executable": bool(summary.get("passed_executable", False)),
        "eval_combined_score": float(summary.get("combined_score") or 0.0),
        "eval_static_score": float(summary.get("static_score") or 0.0),
        "eval_compliance_score": float(summary.get("compliance_score") or 0.0),
        "eval_failure_family": failure["family"],
        "eval_failure_stage": failure["stage"],
        "eval_failure_message": failure["message"],
        "failure_signature": failure_signature(failure),
    }


FAILURE_PLAYBOOK = """
Failure-family repair playbook:
- PyCompileError: remove prose from code, repair unterminated strings, check indentation,
  and keep the workflow graph unchanged.
- ParameterCheckError: inspect the target API call and replace only invalid argument
  names or shapes; do not remove tasks to silence the error.
- ImportError or ModuleNotFoundError: prefer standard orchestrator imports and local
  fallback stubs over adding unavailable third-party dependencies.
- PlatformComplianceError: repair the target-specific contract while preserving task
  identifiers, dependencies, retries, schedule, and observable side effects.
"""


PRESERVATION_CHECKLIST = """
Representation-preservation checklist:
- Preserve task/component identities unless the harness explicitly uses a different
  target-safe spelling.
- Preserve dependency edges from the representation.
- Preserve schedule, retry policy, trigger style, and target orchestrator.
- Prefer local edits over whole-file rewrites.
- Do not replace concrete workflow steps with placeholders merely to pass syntax.
- The repaired artifact must be complete Python code for the requested target.
"""


def build_prompt(
    *,
    case: dict[str, Any],
    condition_cfg: dict[str, Any],
    source_code: str,
    current_code: str,
    evaluation_payload: dict[str, Any],
    attempt_index: int,
    previous_failure: dict[str, Any] | None,
) -> str:
    sections: list[str] = []
    sections.append(
        "You are repairing a failed workflow artifact under a bounded thesis experiment.\n"
        "Return ONLY the complete corrected Python artifact in one ```python code block.\n"
        "Do not include prose outside the code block.\n"
        "The acceptance authority is deterministic orcheval; your self-judgment is not acceptance."
    )
    sections.append(
        "Case metadata:\n"
        f"- target: {case['target']} {case['target_version']}\n"
        f"- pipeline_id: {case['pipeline_id']}\n"
        f"- source model: {case['model_id']}\n"
        f"- source failure family: {case['source_failure_family']}\n"
        f"- source failure stage: {case['source_failure_stage']}"
    )
    sections.append("Original source failure message:\n" + case.get("source_failure_message", "")[:4000])

    if previous_failure:
        sections.append(
            "Previous repair attempt still failed. New failure summary:\n"
            + json.dumps(previous_failure, indent=2, ensure_ascii=False)[:6000]
        )

    sections.append("Current evaluator report excerpt:\n" + compact_json(evaluation_payload, max_chars=12000))

    if condition_cfg.get("include_orchspec") and case.get("orchspec_path"):
        sections.append("Immutable OrchSpec harness:\n```json\n" + read_text(Path(case["orchspec_path"]), 60000) + "\n```")

    if condition_cfg.get("include_pipespec") and case.get("pipespec_path"):
        sections.append("Immutable PipeSpec harness:\n```json\n" + read_text(Path(case["pipespec_path"]), 60000) + "\n```")

    if condition_cfg.get("include_failure_playbook"):
        sections.append(FAILURE_PLAYBOOK.strip())

    if condition_cfg.get("include_preservation_checklist"):
        sections.append(PRESERVATION_CHECKLIST.strip())

    if attempt_index == 1:
        sections.append("Failed source artifact:\n```python\n" + source_code[:90000] + "\n```")
    else:
        sections.append("Current candidate artifact to repair:\n```python\n" + current_code[:90000] + "\n```")

    sections.append(
        "Repair task:\n"
        "Produce a complete corrected Python artifact for the target orchestrator. "
        "Keep the workflow semantics and dependency structure as close as possible to the harness. "
        "Fix the concrete evaluator failure. Output only code."
    )
    return "\n\n---\n\n".join(sections)


def pi_print(prompt: str, *, model: str, session_path: Path, cwd: Path, timeout_s: int) -> dict[str, Any]:
    # DeepInfra custom provider extension
    extension_path = WORKSPACE_ROOT / "extensions" / "deepinfra-provider.js"
    cmd = [
        "pi", "--print",
        "--session", str(session_path),
        "--provider", "deepinfra",
        "--model", model,
        "--extension", str(extension_path),
    ]
    # Pass DeepInfra token from environment
    env = os.environ.copy()
    if "DEEPINFRA_TOKEN" not in env:
        # Try loading from Ch10 .env as fallback
        ch10_env = WORKSPACE_ROOT.parent / "ch10_code_generation_experiment" / ".env"
        if ch10_env.exists():
            for line in ch10_env.read_text().splitlines():
                if line.startswith("DEEPINFRA_TOKEN=") and "=" in line:
                    env["DEEPINFRA_TOKEN"] = line.split("=", 1)[1].strip().strip('"').strip("'")
                    break
    started = time.time()
    try:
        proc = subprocess.run(
            cmd, cwd=str(cwd), input=prompt,
            capture_output=True, text=True, check=False,
            timeout=timeout_s, env=env,
        )
        timed_out = False
        stdout = proc.stdout or ""
        stderr = proc.stderr or ""
        returncode = proc.returncode
    except subprocess.TimeoutExpired as exc:
        timed_out = True
        stdout = exc.stdout or ""
        stderr = (exc.stderr or "") + f"\nTimeout after {timeout_s}s"
        returncode = 124

    return {
        "stdout": stdout,
        "stderr": stderr,
        "returncode": returncode,
        "timed_out": timed_out,
        "duration_s": round(time.time() - started, 4),
    }


def run_case(condition: str, model: str, case: dict[str, Any], *, dry_run: bool = False) -> dict[str, Any]:
    config = load_config()
    condition_cfg = config["conditions"][condition]
    repair_cfg = config["repair"]
    max_attempts = int(repair_cfg["max_attempts"])
    agent_timeout_s = int(repair_cfg["agent_timeout_s"])
    orcheval_timeout_s = int(repair_cfg["orcheval_timeout_s"])

    case_id = case["case_id"]
    run_id = sanitize_id(f"{condition}_{model}_{case_id}")
    run_dir = ensure_dir(ARTIFACTS_DIR / condition / run_id)
    session_path = run_dir / "pi_session.json"
    source_artifact = Path(case["source_artifact_path"])
    source_eval = Path(case["source_evaluation_path"])
    source_code = read_text(source_artifact)
    current_code = source_code
    source_eval_payload = read_json(source_eval)

    shutil.copy2(source_artifact, run_dir / "source_artifact.py")
    shutil.copy2(source_eval, run_dir / "source_orcheval.json")

    record: dict[str, Any] = {
        "run_id": run_id,
        "condition": condition,
        "condition_label": condition_cfg["label"],
        "harness_level": condition_cfg["harness_level"],
        "model": model,
        "started_at": utc_now_iso(),
        "acceptance_authority": repair_cfg["acceptance_authority"],
        "max_attempts": max_attempts,
        "recovered": False,
        "recovered_attempt": None,
        "stopped_reason": "not_started",
        **case,
        "prompt_includes_failure_playbook": bool(condition_cfg.get("include_failure_playbook")),
        "prompt_includes_preservation_checklist": bool(condition_cfg.get("include_preservation_checklist")),
    }

    if dry_run:
        record["stopped_reason"] = "dry_run"
        record["finished_at"] = utc_now_iso()
        return record

    attempts: list[dict[str, Any]] = []
    seen_signatures: set[str] = set()
    previous_failure: dict[str, Any] | None = None

    for attempt_index in range(1, max_attempts + 1):
        attempt_started = utc_now_iso()
        prompt = build_prompt(
            case=case,
            condition_cfg=condition_cfg,
            source_code=source_code,
            current_code=current_code,
            evaluation_payload=source_eval_payload if attempt_index == 1 else previous_failure or {},
            attempt_index=attempt_index,
            previous_failure=previous_failure,
        )
        write_text(run_dir / f"attempt_{attempt_index}.prompt.txt", prompt)

        agent = pi_print(prompt, model=model, session_path=session_path, cwd=run_dir, timeout_s=agent_timeout_s)
        write_text(run_dir / f"attempt_{attempt_index}.stdout.txt", agent["stdout"])
        write_text(run_dir / f"attempt_{attempt_index}.stderr.txt", agent["stderr"])

        candidate = extract_code(agent["stdout"])
        candidate_path = run_dir / f"attempt_{attempt_index}.py"
        candidate_extracted = candidate is not None
        if candidate is None:
            candidate = current_code
        write_text(candidate_path, candidate)

        syntax = syntax_check(candidate_path)
        eval_result = evaluate_orcheval(
            candidate_path,
            str(case["target"]),
            str(case["target_version"]),
            timeout_s=orcheval_timeout_s,
        )
        eval_payload = eval_result["eval_payload"]
        write_json(run_dir / f"attempt_{attempt_index}.orcheval.json", eval_payload)
        write_text(run_dir / f"attempt_{attempt_index}.orcheval.stdout.txt", eval_result["eval_stdout"])
        write_text(run_dir / f"attempt_{attempt_index}.orcheval.stderr.txt", eval_result["eval_stderr"])

        eval_summary = summarize_eval(eval_payload)
        source_delta = changed_line_count(source_code, candidate)
        previous_delta = changed_line_count(current_code, candidate)
        candidate_stat = file_stats(candidate_path)
        attempt = {
            "attempt_index": attempt_index,
            "attempt_started_at": attempt_started,
            "attempt_finished_at": utc_now_iso(),
            "agent_returncode": agent["returncode"],
            "agent_timed_out": agent["timed_out"],
            "agent_duration_s": agent["duration_s"],
            "prompt_chars": len(prompt),
            "stdout_chars": len(agent["stdout"]),
            "stderr_chars": len(agent["stderr"]),
            "estimated_prompt_tokens": estimate_tokens(prompt),
            "estimated_output_tokens": estimate_tokens(agent["stdout"]),
            "candidate_extracted": candidate_extracted,
            "candidate_path": str(candidate_path),
            "candidate_bytes": candidate_stat["bytes"],
            "candidate_lines": candidate_stat["lines"],
            "candidate_sha256": candidate_stat["sha256"],
            "line_delta_vs_source": source_delta,
            "line_delta_vs_previous": previous_delta,
            "changed_line_ratio_vs_source": (
                round(source_delta / max(1, int(case["source_artifact_lines"])), 4)
            ),
            **syntax,
            "eval_duration_s": eval_result["eval_duration_s"],
            "eval_returncode": eval_result["eval_returncode"],
            "eval_timed_out": eval_result["eval_timed_out"],
            **eval_summary,
        }
        attempts.append(attempt)
        current_code = candidate

        if eval_summary["eval_passed_executable"]:
            record["recovered"] = True
            record["recovered_attempt"] = attempt_index
            record["stopped_reason"] = "recovered"
            break

        sig = eval_summary["failure_signature"]
        previous_failure = {
            "family": eval_summary["eval_failure_family"],
            "stage": eval_summary["eval_failure_stage"],
            "message": eval_summary["eval_failure_message"],
            "signature": sig,
            "syntax_valid": syntax["syntax_valid"],
            "eval_returncode": eval_result["eval_returncode"],
        }
        if repair_cfg.get("repeat_failure_stop") and sig in seen_signatures:
            record["stopped_reason"] = "repeated_failure_signature"
            break
        seen_signatures.add(sig)
    else:
        record["stopped_reason"] = "attempt_budget_exhausted"

    record["attempts"] = attempts
    record["attempt_count"] = len(attempts)
    final_attempt = attempts[-1] if attempts else {}
    record["final_passed_executable"] = bool(final_attempt.get("eval_passed_executable", False))
    record["final_combined_score"] = float(final_attempt.get("eval_combined_score", 0.0) or 0.0)
    record["final_static_score"] = float(final_attempt.get("eval_static_score", 0.0) or 0.0)
    record["final_compliance_score"] = float(final_attempt.get("eval_compliance_score", 0.0) or 0.0)
    record["score_delta"] = round(record["final_combined_score"] - record["source_combined_score"], 4)
    record["final_failure_family"] = final_attempt.get("eval_failure_family", "")
    record["final_failure_stage"] = final_attempt.get("eval_failure_stage", "")
    record["total_estimated_prompt_tokens"] = sum(int(a.get("estimated_prompt_tokens", 0)) for a in attempts)
    record["total_estimated_output_tokens"] = sum(int(a.get("estimated_output_tokens", 0)) for a in attempts)
    record["max_changed_line_ratio_vs_source"] = max(
        [float(a.get("changed_line_ratio_vs_source", 0.0)) for a in attempts] or [0.0]
    )
    record["finished_at"] = utc_now_iso()

    return record


def flatten_record(record: dict[str, Any]) -> dict[str, Any]:
    flat = {k: v for k, v in record.items() if k != "attempts" and not isinstance(v, (dict, list))}
    attempts = record.get("attempts") or []
    for key in [
        "attempt_index",
        "eval_passed_executable",
        "eval_combined_score",
        "eval_failure_family",
        "eval_failure_stage",
        "changed_line_ratio_vs_source",
        "estimated_prompt_tokens",
        "estimated_output_tokens",
    ]:
        flat[f"final_attempt_{key}"] = attempts[-1].get(key) if attempts else None
    return flat


def write_aggregate(records: list[dict[str, Any]]) -> Path:
    ensure_dir(AGGREGATES_DIR)
    path = AGGREGATES_DIR / "all_runs.csv"
    flat = [flatten_record(r) for r in records]
    fieldnames = sorted(set().union(*(row.keys() for row in flat))) if flat else []
    with path.open("w", newline="", encoding="utf-8") as f:
        writer = csv.DictWriter(f, fieldnames=fieldnames, extrasaction="ignore")
        writer.writeheader()
        writer.writerows(flat)
    return path


def parse_csv_set(value: str | None) -> set[str] | None:
    if not value:
        return None
    return {item.strip() for item in value.split(",") if item.strip()}


def main() -> None:
    parser = argparse.ArgumentParser(description="Run representation-harnessed repair experiments.")
    parser.add_argument("--build-population", action="store_true", help="Build and write selected population only.")
    parser.add_argument("--batch", action="store_true", help="Run all selected cases across conditions.")
    parser.add_argument("--dry-run", action="store_true", help="Print/write planned runs without invoking agents.")
    parser.add_argument("--condition", choices=list(load_config()["conditions"].keys()))
    parser.add_argument("--model", default=load_config()["models"][0]["id"])
    parser.add_argument("--case-index", type=int, help="Run one case by index in selected population.")
    parser.add_argument("--case-id", help="Run one case by case_id/source experiment id.")
    parser.add_argument("--limit", type=int, help="Limit selected population.")
    parser.add_argument("--targets", help="Comma-separated target filter.")
    parser.add_argument("--families", help="Comma-separated source failure-family filter.")
    parser.add_argument("--include-without-orchspec", action="store_true", help="Allow cases without gold OrchSpec.")
    args = parser.parse_args()

    targets = parse_csv_set(args.targets)
    families = parse_csv_set(args.families)
    population = build_population(
        targets=targets,
        families=families,
        limit=args.limit,
        require_orchspec=not args.include_without_orchspec,
    )
    population_path = POPULATION_DIR / "selected_population.jsonl"
    write_jsonl(population_path, population)

    print(f"Selected population: {len(population)} cases")
    print(f"Population file: {population_path}")
    if args.build_population and not args.batch and args.case_index is None and not args.case_id:
        for i, case in enumerate(population[:20]):
            print(
                f"[{i}] {case['case_id']} | {case['target']} | "
                f"{case['source_failure_family']} | {case['pipeline_id']}"
            )
        return

    if not population:
        print("No cases selected.")
        return

    if args.case_id:
        selected = [
            c for c in population
            if c["case_id"] == args.case_id or c["source_experiment_id"] == args.case_id
        ]
        if not selected:
            raise SystemExit(f"Case not found: {args.case_id}")
    elif args.case_index is not None:
        selected = [population[args.case_index]]
    else:
        selected = population

    conditions = [args.condition] if args.condition else list(load_config()["conditions"].keys())
    if not args.batch and len(selected) > 1:
        selected = selected[:1]

    records: list[dict[str, Any]] = []
    planned = [(condition, case) for condition in conditions for case in selected]
    for index, (condition, case) in enumerate(planned, start=1):
        print(
            f"[{index}/{len(planned)}] {condition} | {args.model} | "
            f"{case['case_id']} | {case['target']} | {case['source_failure_family']}"
        )
        record = run_case(condition, args.model, case, dry_run=args.dry_run)
        record_path = RECORDS_DIR / f"{record['run_id']}.json"
        write_json(record_path, record)
        records.append(record)
        if args.dry_run:
            print("  dry_run")
        else:
            print(
                f"  recovered={record['recovered']} attempts={record.get('attempt_count')} "
                f"score_delta={record.get('score_delta')}"
            )

    aggregate_path = write_aggregate(records)
    print(f"Aggregate CSV: {aggregate_path}")


if __name__ == "__main__":
    main()
