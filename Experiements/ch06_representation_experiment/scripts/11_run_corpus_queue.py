#!/usr/bin/env python3
"""Run the Chapter 6 extraction pipeline over the queued corpus subset."""

from __future__ import annotations

import argparse
import csv
import os
import sys
from pathlib import Path

from _toolchain import ROOT, VENV_PYTHON, ensure_toolchain, load_local_env, load_study_config, run_command


def parse_args() -> argparse.Namespace:
    load_local_env()
    study = load_study_config()
    default_max_tokens = int(
        os.environ.get("CH06_DEFAULT_MAX_TOKENS")
        or study.get("run_policy", {}).get("default_max_tokens", 20000)
    )
    parser = argparse.ArgumentParser()
    parser.add_argument("--model-id", default=os.environ.get("CH06_DEFAULT_MODEL_ID", "gpt_oss_120b"))
    parser.add_argument("--run-id", default=os.environ.get("CH06_DEFAULT_RUN_ID", "corpus01"))
    parser.add_argument(
        "--queue-file",
        default=str(ROOT / "manifests" / "corpus_run_queue.csv"),
    )
    parser.add_argument("--limit", type=int)
    parser.add_argument("--max-tokens", type=int, default=default_max_tokens)
    parser.add_argument("--include-portability", action="store_true")
    parser.add_argument("--dry-run", action="store_true")
    return parser.parse_args()


def _load_queue(queue_file: Path) -> list[dict[str, str]]:
    if not queue_file.exists():
        raise SystemExit(f"Queue file not found: {queue_file}")
    with queue_file.open(newline="", encoding="utf-8") as handle:
        rows = list(csv.DictReader(handle))
    return [row for row in rows if row.get("ready_for_extraction") == "yes"]


def _script_path(name: str) -> Path:
    return ROOT / "scripts" / name


def _invoke(
    script_name: str,
    pipeline_id: str,
    model_id: str,
    run_id: str,
    *,
    max_tokens: int,
    dry_run: bool,
) -> int:
    argv = [
        VENV_PYTHON,
        _script_path(script_name),
        "--pipeline-id",
        pipeline_id,
        "--model-id",
        model_id,
        "--run-id",
        run_id,
    ]
    if script_name == "03_extract_pipespec.py":
        argv.extend(["--max-tokens", str(max_tokens)])
    if dry_run:
        print(" ".join(str(part) for part in argv))
        return 0
    result = run_command(argv)
    return result.returncode


def main() -> None:
    args = parse_args()
    ensure_toolchain()
    load_local_env()
    queue_rows = _load_queue(Path(args.queue_file))
    if args.limit is not None:
        queue_rows = queue_rows[: args.limit]

    if not queue_rows:
        print("No ready pipelines found in queue.")
        return

    stage_scripts = [
        "03_extract_pipespec.py",
        "04_validate_and_repair.py",
        "05_compile_opos.py",
    ]
    if args.include_portability:
        stage_scripts.append("07_evaluate_portability.py")

    failures = 0
    for row in queue_rows:
        pipeline_id = row["pipeline_id"]
        print(f"[pipeline] {pipeline_id}")
        for script_name in stage_scripts:
            print(f"  [stage] {script_name}")
            code = _invoke(
                script_name,
                pipeline_id,
                args.model_id,
                args.run_id,
                max_tokens=args.max_tokens,
                dry_run=args.dry_run,
            )
            if code != 0:
                failures += 1
                print(f"  [error] {script_name} exited with code {code}", file=sys.stderr)
                break

    if failures:
        raise SystemExit(failures)


if __name__ == "__main__":
    main()
