# Chapter 11 -- Representation-Harnessed Agentic Repair

This workspace evaluates whether **PipeSpec** and **OrchSpec** can serve as harnesses
for coding agents repairing failed workflow artifacts.

The main source population is the failed `opos_llm_assisted` subset from the Chapter 10
`core01` run. The experiment does not rerun the full generation pipeline. Instead, it
asks whether different levels of structured context improve bounded repair.

## Main Design

See [EXPERIMENT_PLAN_AGENTIC.md](EXPERIMENT_PLAN_AGENTIC.md) and
[docs/experiment_protocol.md](docs/experiment_protocol.md).

### Harness Conditions

| Condition | Label | Context |
|-----------|-------|---------|
| `C0_ERROR_ONLY` | Error-only repair | Failed artifact + evaluator report |
| `C1_ORCHSPEC` | OrchSpec harness | C0 + gold OrchSpec |
| `C2_PIPESPEC_ORCHSPEC` | Full representation harness | C1 + gold PipeSpec |
| `C3_FULL_HARNESS` | Full harness + playbook | C2 + failure playbook + preservation checklist |

`orcheval` is the sole acceptance authority in every condition.

PISCES is not part of the main experiment. Sustainability can be evaluated later as an
exploratory follow-up on recovered artifacts.

## Models

All 3 models from the Ch10 DeepInfra pool, accessed via pi custom provider extension:

| Model ID | Family | Role |
|----------|--------|------|
| `deepseek-ai/DeepSeek-V3.1` | DeepSeek | Primary repair (strongest Ch10 performer) |
| `Qwen/Qwen3.6-35B-A3B` | Qwen (MoE) | Medium tier |
| `google/gemma-4-26B-A4B-it` | Google | Efficiency |

## Quick Start

```bash
cd "/Users/abubakarialidu/Desktop/Plan for thesis/Experiements/ch11_agentic_repair_experiment"

# Inspect the selected failed Ch10 population.
python scripts/run_experiment.py --build-population --dry-run --limit 20

# Run a dry-run matrix over a small population.
python scripts/run_experiment.py --batch --dry-run --limit 6

# Run one harnessed repair case.
python scripts/run_experiment.py \
  --condition C1_ORCHSPEC \
  --model deepseek-v3 \
  --case-index 0

# Run a bounded batch. Start small.
python scripts/run_experiment.py \
  --batch \
  --model deepseek-v3 \
  --limit 12
```

## Output Structure

```text
results/harness_repair/
├── population/
│   └── selected_population.jsonl
├── artifacts/
│   └── {condition}/{case_id}/
│       ├── source_artifact.py
│       ├── attempt_1.py
│       ├── attempt_1.stdout.txt
│       ├── attempt_1.stderr.txt
│       └── attempt_1.orcheval.json
├── records/
│   └── {condition}_{case_id}_{model}.json
└── aggregates/
    └── all_runs.csv
```

## Metrics Collected

- Source failure family, stage, message, issue counts, and source scores.
- Harness availability and size for PipeSpec and OrchSpec.
- Attempt count, duration, syntax validity, `orcheval` scores, and failure transitions.
- Prompt/output character counts and rough token estimates.
- Candidate artifact size, line count, and changed-line ratios.
- Recovery status and score deltas.



## Setup

```bash
# 1. Copy and configure environment
cp .env.example .env
# Edit .env with your DEEPINFRA_TOKEN from https://deepinfra.com/dash/api_keys

# 2. Install pi coding agent (if not already)
brew install pi

# 3. Install orcheval for acceptance evaluation
pip install -e /Users/abubakarialidu/orcheval

# 4. Verify pi can see DeepInfra models
pi --extension extensions/deepinfra-provider.js \
   --provider deepinfra \
   --list-models deepseek
```
