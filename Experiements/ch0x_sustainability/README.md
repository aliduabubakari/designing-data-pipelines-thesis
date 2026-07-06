# Ch0x — Sustainability Experiment

**Sustainability of Direct vs. OPOS-Mediated Workflow Generation**

This workspace evaluates the sustainability impact of two code-generation routes:

- **Direct**: Natural language → LLM → Target code (Airflow/Prefect/Dagster)
- **OPOS-Mediated**: Natural language → LLM → OPOS IR → Code generator → Target code

Using [PISCES](https://github.com/aliduabubakari/pisces) for sustainability measurement
(eco-design heuristics, carbon tracking, runtime energy evaluation).

## Quick Start

```bash
cd "/Users/abubakarialidu/Desktop/Plan for thesis/Experiements/ch0x_sustainability"

# 1. Set up environment
cp .env.example .env
# Edit .env if you want to customize PISCES settings

# 2. Run PISCES on all generated artifacts (from Ch10 experiment)
python scripts/01_run_pisces_evaluation.py

# For a test run on just 5 artifacts:
python scripts/01_run_pisces_evaluation.py --limit 5

# 3. Flatten PISCES reports into CSV
python scripts/02_aggregate_results.py

# 4. Merge with generation records and orcheval scores
python scripts/03_merge_with_orcheval.py

# 5. Statistical analysis
python scripts/04_statistical_analysis.py

# 6. Generate plots (requires matplotlib)
python scripts/05_plot_results.py
```

## Pipeline

```
Ch10 generated artifacts (.py)
        │
        ▼
01_run_pisces_evaluation.py    ──→ results/screening01/pisces_reports/{direct,mediated}/*.json
        │
        ▼
02_aggregate_results.py        ──→ results/screening01/pisces_metrics_flat.csv
        │
        ▼
03_merge_with_orcheval.py      ──→ results/screening01/full_dataset.csv
        │
        ▼
04_statistical_analysis.py     ──→ results/screening01/analysis/*.csv + analysis_report.md
        │
        ▼
05_plot_results.py             ──→ results/screening01/analysis/*.png
```

## Configuration

| Env Variable | Default | Description |
|-------------|---------|-------------|
| `PISCES_ENERGY_MODE` | `fuzz_fill` | Energy evaluation mode |
| `PISCES_MAX_ROWS` | `100` | Max rows for representative workload |
| `PISCES_MAX_TASKS` | `25` | Max tasks to exercise |
| `PISCES_TIMEOUT_S` | `120` | Timeout per PISCES evaluation |
| `PISCES_CARBON_COUNTRY` | `ITA` | Country ISO for carbon intensity |
| `PISCES_CARBON_SCALE_FACTOR` | `50` | Scale factor for carbon estimates |
| `PISCES_SEED` | `1729` | Random seed for deterministic data |

## Input Data

This experiment **does not re-generate code**. It uses the already-generated
artifacts from:

```
../ch10_code_generation_experiment/results/screening01/
├── generated/direct/    (126 .py files)
└── generated/mediated/  (126 .py files)
```

## Outputs

| File | Description |
|------|-------------|
| `results/screening01/pisces_reports/` | Raw PISCES JSON reports |
| `results/screening01/pisces_metrics_flat.csv` | Flattened sustainability metrics |
| `results/screening01/full_dataset.csv` | Merged dataset (generation + orcheval + PISCES) |
| `results/screening01/analysis/descriptive_stats.csv` | Per-route means, SDs |
| `results/screening01/analysis/hypothesis_tests.csv` | Paired t-tests and Wilcoxon results |
| `results/screening01/analysis/effect_sizes_by_*.csv` | Subgroup effect sizes |
| `results/screening01/analysis/mediation_results.csv` | Mediation analysis |
| `results/screening01/analysis/tradeoff_analysis.csv` | Generation-vs-runtime trade-off |
| `results/screening01/analysis/analysis_report.md` | Markdown analysis report |
| `results/screening01/analysis/*.png` | Publication-ready figures |

## Requirements

- Python 3.10+
- PISCES installed (`pip install -e /Users/abubakarialidu/PISCES`)
- CodeCarbon (included with PISCES `[energy]` extra)
- matplotlib (optional, for plots)

## Experiment Design

See [EXPERIMENT_PLAN.md](EXPERIMENT_PLAN.md) for the complete experimental design,
hypotheses, statistical analysis plan, and pre-registration.
