#!/usr/bin/env bash
set -euo pipefail

ROOT="/Users/abubakarialidu/Desktop/Plan for thesis/Experiements/ch06_representation_experiment"
PIPESPEC_REPO="/Users/abubakarialidu/pipespec"
OPOS_REPO="/Users/abubakarialidu/opos"

python3 -m venv "$ROOT/.venv"
source "$ROOT/.venv/bin/activate"
python -m pip install --upgrade pip
python -m pip install -e "$PIPESPEC_REPO" -e "$OPOS_REPO"
python -m pip install openai

echo "Toolchain ready in: $ROOT/.venv"
echo "Activate with: source '$ROOT/.venv/bin/activate'"
