#!/usr/bin/env python3
"""Compile PipeSpec documents into OPOS using the installed local OPOS CLI."""

from __future__ import annotations

import argparse
import json
from pathlib import Path

from _toolchain import (
    ROOT,
    command_path,
    ensure_toolchain,
    load_run_matrix,
    merge_run_rows,
    read_json,
    run_command,
    run_dir,
    write_json,
    write_run_matrix,
)


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser()
    parser.add_argument("--pipeline-id")
    parser.add_argument("--model-id")
    parser.add_argument("--run-id")
    return parser.parse_args()


def report_is_ok(report_path: Path) -> bool:
    if not report_path.exists():
        return False
    return bool(read_json(report_path).get("ok", False))


def write_cli_report(report_path: Path, proc, command: list[str]) -> None:
    if proc.stdout.strip():
        try:
            write_json(report_path, json.loads(proc.stdout))
            return
        except json.JSONDecodeError:
            pass
    write_json(
        report_path,
        {
            "ok": proc.returncode == 0,
            "command": command,
            "stdout": proc.stdout,
            "stderr": proc.stderr,
            "returncode": proc.returncode,
        },
    )


def main() -> None:
    args = parse_args()
    ensure_toolchain()
    compile_cli = command_path("pipespec2opos")
    validate_cli = command_path("opos-validate")
    rows = load_run_matrix()
    updated: list[dict[str, str]] = []

    for row in rows:
        if args.pipeline_id and row["pipeline_id"] != args.pipeline_id:
            continue
        if args.model_id and row["model_id"] != args.model_id:
            continue
        if args.run_id and row["run_id"] != args.run_id:
            continue
        work_dir = run_dir(row["pipeline_id"], row["model_id"], row["run_id"])
        opos_dir = work_dir / "opos"
        opos_dir.mkdir(parents=True, exist_ok=True)
        opos_output = opos_dir / "compiled.opos.json"
        compile_report = opos_dir / "compile_report.json"
        validate_report = opos_dir / "validation_report.json"
        validation_report = Path(row["repaired_validation_report_file"] or row["validation_report_file"] or "")
        pipespec_input = Path(row["repaired_output_file"] or row["raw_output_file"] or "")

        row["opos_output_file"] = ""
        row["opos_compile_report_file"] = ""
        row["opos_validation_report_file"] = ""

        if not pipespec_input.exists():
            updated.append(row)
            continue

        if not report_is_ok(validation_report):
            row["status"] = "repair_failed"
            if not row.get("notes"):
                row["notes"] = "Skipping OPOS compile because no schema-valid PipeSpec artifact is available."
            updated.append(row)
            continue

        compile_cmd = [
            compile_cli,
            pipespec_input,
            "--out",
            opos_output,
            "--format",
            "json",
            "--strict",
            "--json-report",
        ]
        compile_proc = run_command(
            compile_cmd,
            capture_output=True,
        )
        write_cli_report(compile_report, compile_proc, [str(part) for part in compile_cmd])
        row["opos_compile_report_file"] = str(compile_report)

        if compile_proc.returncode != 0 or not opos_output.exists():
            row["status"] = "opos_compile_failed"
            row["notes"] = (compile_proc.stderr or compile_proc.stdout or "").strip()
            updated.append(row)
            continue

        row["opos_output_file"] = str(opos_output)
        validate_cmd = [validate_cli, opos_output, "--json-report", "--strict"]
        validate_proc = run_command(
            validate_cmd,
            capture_output=True,
        )
        write_cli_report(validate_report, validate_proc, [str(part) for part in validate_cmd])
        row["opos_validation_report_file"] = str(validate_report)
        row["status"] = "opos_valid" if validate_proc.returncode == 0 else "opos_invalid"
        row["notes"] = (validate_proc.stderr or validate_proc.stdout or "").strip()
        updated.append(row)

    merged = merge_run_rows(load_run_matrix(), updated)
    write_run_matrix(merged)
    print(f"Processed OPOS stage for {len(updated)} run rows")


if __name__ == "__main__":
    main()
