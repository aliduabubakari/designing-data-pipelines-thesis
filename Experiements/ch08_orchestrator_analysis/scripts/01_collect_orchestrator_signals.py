#!/usr/bin/env python3
from __future__ import annotations

import argparse
import json
import shutil
import subprocess
from datetime import datetime, timezone
from pathlib import Path


ROOT = Path("/Users/abubakarialidu/Desktop/Plan for thesis/Experiements/ch08_orchestrator_analysis")
FURTHER = Path("/Users/abubakarialidu/spec-matters/Further_analysis")
SPEC_MATTERS = FURTHER.parent
RELEASE_SCRIPT = FURTHER / "release_frequency.py"
PYPI_SCRIPT = FURTHER / "orchestrator_pypi_stats.py"


def newest_subdir(path: Path) -> Path | None:
    if not path.exists():
        return None
    dirs = [p for p in path.iterdir() if p.is_dir()]
    if not dirs:
        return None
    return max(dirs, key=lambda p: p.stat().st_mtime)


def run(cmd: list[str], cwd: Path) -> None:
    print("$", " ".join(cmd))
    subprocess.run(cmd, cwd=str(cwd), check=True)


def copy_tree(src: Path, dst: Path) -> None:
    if dst.exists():
        shutil.rmtree(dst)
    shutil.copytree(src, dst)


def main() -> None:
    parser = argparse.ArgumentParser(description="Collect orchestrator ecosystem signals for Chapter 8.")
    parser.add_argument("--run-id", default=f"run_{datetime.now(timezone.utc).strftime('%Y%m%d_%H%M%S')}")
    parser.add_argument("--start-date", default="2022-01-01")
    parser.add_argument("--end-date", default=datetime.now(timezone.utc).strftime("%Y-%m-%d"))
    parser.add_argument("--pypi-days", type=int, default=365)
    parser.add_argument("--include-trends", action="store_true")
    parser.add_argument("--include-stackoverflow", action="store_true")
    parser.add_argument("--include-prerelease", action="store_true")
    args = parser.parse_args()

    run_dir = ROOT / "results" / args.run_id
    run_dir.mkdir(parents=True, exist_ok=True)

    before_release = newest_subdir(FURTHER / "release_analysis") if (FURTHER / "release_analysis").exists() else None
    before_exposure = newest_subdir(SPEC_MATTERS / "exposure_index_results")

    release_cmd = [
        "python3",
        str(RELEASE_SCRIPT),
        "-o",
        "chapter8_release",
        "--start-date",
        args.start_date,
        "--end-date",
        args.end_date,
    ]
    if not args.include_prerelease:
        release_cmd.append("--no-prerelease")
    run(release_cmd, cwd=FURTHER)

    release_dir = newest_subdir(FURTHER / "release_analysis")
    if release_dir is None or release_dir == before_release:
        raise RuntimeError("Release analysis output directory was not created.")
    copy_tree(release_dir, run_dir / "release_frequency")

    pypi_cmd = [
        "python3",
        str(PYPI_SCRIPT),
        "--backend",
        "pypistats",
        "--days",
        str(args.pypi_days),
        "-o",
        "chapter8_pypi.csv",
    ]
    if args.include_trends:
        pypi_cmd.append("--trends")
    if args.include_stackoverflow:
        pypi_cmd.append("--stackoverflow")
    run(pypi_cmd, cwd=FURTHER)

    exposure_dir = newest_subdir(SPEC_MATTERS / "exposure_index_results")
    if exposure_dir is None or exposure_dir == before_exposure:
        raise RuntimeError("Exposure analysis output directory was not created.")
    copy_tree(exposure_dir, run_dir / "pypi_exposure")

    manifest = {
        "run_id": args.run_id,
        "created_at": datetime.now(timezone.utc).isoformat(),
        "start_date": args.start_date,
        "end_date": args.end_date,
        "pypi_days": args.pypi_days,
        "include_trends": args.include_trends,
        "include_stackoverflow": args.include_stackoverflow,
        "include_prerelease": args.include_prerelease,
        "release_frequency_dir": str(run_dir / "release_frequency"),
        "pypi_exposure_dir": str(run_dir / "pypi_exposure"),
    }
    (run_dir / "manifest.json").write_text(json.dumps(manifest, indent=2), encoding="utf-8")
    print(f"Wrote manifest to {run_dir / 'manifest.json'}")


if __name__ == "__main__":
    main()
