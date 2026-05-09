#!/usr/bin/env python3
from __future__ import annotations

import argparse
import re
from collections import OrderedDict
from datetime import date
from pathlib import Path
from typing import Any

import requests

from _common import WORKSPACE_ROOT, load_env_file, write_csv_rows, write_json


DEEPINFRA_HOME = "https://deepinfra.com/"
MODEL_ID_PATTERN = re.compile(r'href="/([A-Za-z0-9_.-]+/[A-Za-z0-9_.:-]+)"')
BLOCKLIST_TOKENS = {
    "tts",
    "speech",
    "whisper",
    "ocr",
    "embedding",
    "rerank",
    "diffusion",
    "flux",
    "vl",
    "vision",
    "audio",
    "asr",
}
FAMILY_PRIORITY = ["qwen", "gemma", "deepseek", "glm", "step", "llama", "mistral"]


def fetch_homepage() -> str:
    response = requests.get(DEEPINFRA_HOME, timeout=30)
    response.raise_for_status()
    return response.text


def infer_family(model_id: str) -> str:
    lower = model_id.lower()
    if lower.startswith("qwen/"):
        return "qwen"
    if "gemma" in lower:
        return "gemma"
    if "deepseek" in lower:
        return "deepseek"
    if "glm" in lower:
        return "glm"
    if lower.startswith("stepfun-ai/") or "/step-" in lower:
        return "step"
    if "llama" in lower:
        return "llama"
    if "mistral" in lower:
        return "mistral"
    return model_id.split("/", 1)[0].lower()


def infer_scale_fields(model_id: str) -> tuple[str, str, str]:
    match = re.search(r"(\d+(?:\.\d+)?)B(?:-A(\d+(?:\.\d+)?)B)?", model_id, flags=re.IGNORECASE)
    if not match:
        return ("unknown", "unknown", "unknown")
    total = match.group(1)
    active = match.group(2)
    total_value = float(total)
    if active:
        architecture = "moe"
    else:
        architecture = "dense"
    if total_value <= 8:
        tier = "small"
    elif total_value <= 40:
        tier = "medium"
    elif total_value <= 130:
        tier = "large"
    else:
        tier = "frontier"
    scale_label = f"{total}B"
    if active:
        scale_label = f"{total}B-A{active}B"
    return (scale_label, tier, architecture)


def screening_eligible(model_id: str, family: str) -> bool:
    lower = model_id.lower()
    if any(token in lower for token in BLOCKLIST_TOKENS):
        return False
    if family not in set(FAMILY_PRIORITY):
        return False
    return True


def dedupe_models(model_ids: list[str]) -> list[str]:
    ordered: OrderedDict[str, None] = OrderedDict()
    for model_id in model_ids:
        clean = model_id.strip().rstrip('">').strip()
        if "/" not in clean:
            continue
        if clean.count("/") != 1:
            continue
        ordered[clean] = None
    return list(ordered.keys())


def rank_key(row: dict[str, Any]) -> tuple[int, int, str]:
    family = str(row["family"])
    family_rank = FAMILY_PRIORITY.index(family) if family in FAMILY_PRIORITY else len(FAMILY_PRIORITY)
    tier_rank_map = {"small": 0, "medium": 1, "large": 2, "frontier": 3, "unknown": 4}
    tier_rank = tier_rank_map.get(str(row["tier"]), 4)
    return (family_rank, tier_rank, str(row["model_id"]))


def build_rows(model_ids: list[str]) -> list[dict[str, Any]]:
    rows: list[dict[str, Any]] = []
    for model_id in model_ids:
        family = infer_family(model_id)
        scale_label, tier, architecture = infer_scale_fields(model_id)
        rows.append(
            {
                "model_id": model_id,
                "family": family,
                "scale_label": scale_label,
                "tier": tier,
                "architecture_style": architecture,
                "screening_eligible": screening_eligible(model_id, family),
                "core_candidate": screening_eligible(model_id, family),
                "notes": "",
            }
        )
    return sorted(rows, key=rank_key)


def recommend_core_subset(rows: list[dict[str, Any]]) -> list[str]:
    chosen: list[str] = []
    per_family: dict[str, int] = {}
    seen_family_arch: set[tuple[str, str]] = set()
    tier_preference = {"small": 0, "medium": 1, "large": 2, "frontier": 3, "unknown": 4}

    sorted_rows = sorted(
        [row for row in rows if row["core_candidate"]],
        key=lambda row: (
            FAMILY_PRIORITY.index(row["family"]) if row["family"] in FAMILY_PRIORITY else len(FAMILY_PRIORITY),
            tier_preference.get(row["tier"], 4),
            row["model_id"],
        ),
    )

    for row in sorted_rows:
        family = str(row["family"])
        architecture = str(row["architecture_style"])
        if per_family.get(family, 0) >= 2:
            continue
        pair = (family, architecture)
        if pair in seen_family_arch and architecture != "unknown":
            continue
        chosen.append(str(row["model_id"]))
        per_family[family] = per_family.get(family, 0) + 1
        seen_family_arch.add(pair)
        if len(chosen) >= 12:
            break
    return chosen


def main() -> None:
    parser = argparse.ArgumentParser(description="Discover currently surfaced DeepInfra text-generation models.")
    parser.add_argument("--run-id", default="run01")
    args = parser.parse_args()

    load_env_file()
    html = fetch_homepage()
    model_ids = dedupe_models(MODEL_ID_PATTERN.findall(html))
    rows = build_rows(model_ids)
    chosen_core = set(recommend_core_subset(rows))

    for row in rows:
        row["recommended_for_core"] = row["model_id"] in chosen_core
        row["discovered_on"] = date.today().isoformat()

    result_dir = WORKSPACE_ROOT / "results" / args.run_id
    manifest_dir = WORKSPACE_ROOT / "manifests"

    write_json(
        result_dir / "deepinfra_discovery_raw.json",
        {
            "source_url": DEEPINFRA_HOME,
            "run_id": args.run_id,
            "model_count": len(rows),
            "models": rows,
        },
    )
    fieldnames = [
        "model_id",
        "family",
        "scale_label",
        "tier",
        "architecture_style",
        "screening_eligible",
        "core_candidate",
        "recommended_for_core",
        "discovered_on",
        "notes",
    ]
    write_csv_rows(result_dir / "deepinfra_models.csv", rows, fieldnames)
    write_csv_rows(manifest_dir / "deepinfra_models_latest.csv", rows, fieldnames)
    write_json(
        result_dir / "discovery_summary.json",
        {
            "run_id": args.run_id,
            "total_models": len(rows),
            "screening_eligible": sum(1 for row in rows if row["screening_eligible"]),
            "recommended_for_core": sorted(chosen_core),
        },
    )
    print(f"Discovered {len(rows)} surfaced DeepInfra model identifiers")
    print(f"Wrote catalog to {result_dir / 'deepinfra_models.csv'}")
    print(f"Updated latest catalog at {manifest_dir / 'deepinfra_models_latest.csv'}")


if __name__ == "__main__":
    main()
