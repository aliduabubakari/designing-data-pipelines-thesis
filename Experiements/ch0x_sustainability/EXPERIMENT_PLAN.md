# Experiment Plan: Sustainability of Direct vs. OPOS-Mediated Workflow Generation

**Chapter**: Ch0x — Sustainability Assessment of Generated Workflows  
**Workspace**: `Experiements/ch0x_sustainability`  
**Date**: 2026-07-05  
**Status**: Planning → Implementation

---

## 1. Motivation and Research Question

Chapters 6–10 of this thesis establish that an OPOS-mediated generation pipeline
(`Canonical Intent → OPOS IR → Target Code`) outperforms direct text-to-code generation
(`Natural Language → Target Code`) on executability, code quality, and platform compliance.
Chapter 9 defines a sustainability-aware evaluator $\Omega_{\tau}(a)$ but a systematic
comparative application is missing.

**Central research question:**

> Does OPOS-mediated generation produce more *sustainable* workflow code than direct
> text-to-code generation, and if so, through what mechanisms?

**Secondary questions:**

1. Are eco-design violations (poke-mode sensors, sequential chains, excessive XCom)
   less frequent in OPOS-mediated output?
2. Does OPOS-mediated code consume less energy at import/build time?
3. Does OPOS-mediated code consume less energy during bounded representative runtime?
4. Is the higher upfront carbon cost of mediated generation (more tokens, more API calls)
   amortized by lower runtime carbon over the pipeline's lifetime?
5. Do structural properties of the generated code (task count, edge count, parallelism)
   mediate the relationship between generation route and sustainability?

---

## 2. Hypotheses

| ID | Hypothesis | Direction | Primary Metric |
|----|------------|-----------|----------------|
| **H1** | OPOS-mediated artifacts have fewer eco-design violations than direct artifacts | $\mu_{\text{OPOS}} < \mu_{\text{direct}}$ | Count of fired eco-design rules (major+minor) |
| **H2** | OPOS-mediated artifacts have lower import/build carbon emissions | $\mu_{\text{OPOS}} < \mu_{\text{direct}}$ | `carbon_tracking.emissions_kgco2eq` at import |
| **H3** | OPOS-mediated artifacts consume less runtime energy under representative workloads | $\mu_{\text{OPOS}} < \mu_{\text{direct}}$ | `energy.measurements.runtime.energy_profile.energy_consumed_kwh` |
| **H4** | OPOS-mediated artifacts have better structural sustainability scores | $\mu_{\text{OPOS}} > \mu_{\text{direct}}$ | `energy.heuristic.scores.sustainability_index` |
| **H5** | The sustainability advantage of OPOS mediation is partially mediated by code quality and executability | Indirect effect > 0 | Mediation analysis via orcheval SAT/compliance scores |
| **H6** | Generation-time carbon cost is amortized by runtime savings within a realistic yearly run count | Break-even < 365 runs | Token-count × carbon intensity vs. annual runtime emissions delta |

---

## 3. Experimental Design

### 3.1 Independent Variable
- **Generation Route**: `direct_plain` vs. `opos_llm_assisted`
  - Direct: LLM receives a natural-language pipeline description → emits target code
  - OPOS-mediated: LLM receives natural language → emits OPOS intermediate representation → lowered to target code via `pipeline-codegen`

### 3.2 Controlled Variables (from Ch10 screening matrix)
- **Models** (14): DeepSeek-V3.1, DeepSeek-V3.2-Exp, DeepSeek-V4-Flash, DeepSeek-V4-Pro,
  Gemma-4-26B, Llama-4-Maverick-17B, Llama-4-Scout-17B, Qwen3.6-35B-A3B, Qwen3.6-235B-A22B,
  Qwen3.6-30B-A3B, Qwen3.6-14B, Qwen3.6-4B, Step-3.5-Flash, Zephyr-141B
- **Pipelines** (3): global_dag (complex), synthetic_fan_out_fan_in (medium),
  synthetic_docker_pipeline (simple)
- **Targets** (3): Airflow 2.8, Prefect 2.x, Dagster 1.8
- **Replicates**: 1 per cell (252 total runs)

### 3.3 Dependent Variables (PISCES Metrics)

#### A. Static Eco-Design Heuristics (always available)
| Metric | Type | Description |
|--------|------|-------------|
| `eco_rule_count_total` | Integer | Total fired eco-design rules |
| `eco_rule_count_major` | Integer | Major-severity rules (e.g., SENSOR_POKE_MODE) |
| `eco_rule_count_minor` | Integer | Minor-severity rules (e.g., DEEP_SEQUENTIAL_CHAIN) |
| `eco_rule_count_info` | Integer | Info-severity rules |
| `sustainability_index` | Float | Composite structural sustainability score |
| `parallelism_index` | Float | Task count / critical path length |
| `fan_out_max` | Integer | Maximum fan-out from any single task |

#### B. Import/Build Carbon (when `--track-carbon` is enabled)
| Metric | Type | Description |
|--------|------|-------------|
| `import_energy_kwh` | Float | Energy consumed during import/build |
| `import_emissions_kgco2eq` | Float | CO₂ equivalent during import/build |
| `import_duration_s` | Float | Duration of import/build phase |

#### C. Runtime Energy (via `fuzz_fill` mode)
| Metric | Type | Description |
|--------|------|-------------|
| `runtime_energy_kwh` | Float | Energy consumed during representative runtime |
| `runtime_emissions_kgco2eq` | Float | CO₂ equivalent during representative runtime |
| `runtime_duration_s` | Float | Duration of representative runtime |
| `rows_processed` | Integer | Rows used in representative workload |
| `tasks_exercised` | Integer | Tasks exercised during runtime |
| `energy_per_1k_rows_kwh` | Float | Normalized energy per 1k rows |

#### D. Generation Cost (from Ch10 metadata)
| Metric | Type | Description |
|--------|------|-------------|
| `gen_input_tokens` | Integer | Prompt tokens consumed |
| `gen_output_tokens` | Integer | Completion tokens consumed |
| `gen_duration_s` | Float | Wall-clock duration of generation |

### 3.4 Evidence Tiers
PISCES labels every result by evidence strength:

| Tier | What It Means | Available For |
|------|---------------|---------------|
| `static` | Heuristic rules only; no execution | All artifacts (even non-executable) |
| `import_build` | Import + DAG build measured | Python artifacts that parse |
| `representative_runtime` | Bounded local workload with generated data | Artifacts that pass import and have runnable tasks |

---

## 4. Procedure

### Phase 1: PISCES Batch Evaluation
**Script**: `scripts/01_run_pisces_evaluation.py`

1. Walk all generation records from `ch10_code_generation_experiment/results/screening01/records/{direct,mediated}/`
2. For each record where `status == "generated"` and `artifact_file` exists:
   - Validate that the artifact `.py` file is still present
   - Run PISCES `run_unified_energy_evaluation()` with:
     - `orchestrator = row["target"]`
     - `enable_energy_evaluation = True`
     - `energy_mode = "fuzz_fill"` (deterministic, no LLM needed)
     - `track_carbon = True`
     - `carbon_country_iso = "ITA"`
     - `carbon_scale_factor = 50`
     - `energy_max_rows = 100`
     - `energy_max_tasks = 25`
     - `energy_timeout_s = 120`
   - Store the PISCES JSON report under `results/screening01/pisces_reports/{route_family}/{experiment_id}.json`
   - Record a status entry under `results/screening01/records/pisces/{experiment_id}.json`
3. Write a combined status CSV: `results/screening01/pisces_evaluation_records.csv`

### Phase 2: Aggregation
**Script**: `scripts/02_aggregate_results.py`

1. Load all PISCES report JSONs
2. Extract flattened metrics into a structured DataFrame/CSV
3. Join with generation records (model, pipeline, target, route)
4. Handle missing data (non-executable artifacts → static-only results)
5. Output: `results/screening01/pisces_metrics_flat.csv`

### Phase 3: Merge with orcheval Scores
**Script**: `scripts/03_merge_with_orcheval.py`

1. Load orcheval evaluation records from `ch10_code_generation_experiment/results/screening01/records/evaluation/`
2. Left-join on `experiment_id`
3. This creates the full dataset with: generation metadata + code quality scores + sustainability metrics
4. Output: `results/screening01/full_dataset.csv`

### Phase 4: Statistical Analysis
**Script**: `scripts/04_statistical_analysis.py`

1. **Descriptive statistics**: Per-route means, medians, SDs for all dependent variables
2. **Paired comparisons**: For each (model × pipeline × target) matched pair:
   - Paired t-test or Wilcoxon signed-rank (depending on normality)
   - Cohen's d effect size
3. **Aggregate meta-analysis**: Overall effect size across all matched pairs
4. **Mediation analysis**: 
   - Does executability (`passed_executable`) mediate the route → sustainability relationship?
   - Does code quality (`static_score`, `compliance_score`) mediate?
   - Baron-Kenny three-step method with bootstrapped confidence intervals
5. **Trade-off analysis**: 
   - Compute per-generation carbon cost from token usage
   - Compare with estimated annual runtime carbon savings
   - Determine break-even point

### Phase 5: Visualization
**Script**: `scripts/05_plot_results.py`

1. Forest plot of per-model effect sizes (H1–H4)
2. Scatter: sustainability index vs. code quality score, colored by route
3. Bar chart: eco-design rule frequency by route × orchestrator
4. Break-even plot: runs needed to amortize generation cost
5. Mediation path diagram with standardized coefficients

---

## 5. Data Flow

```
ch10_code_generation_experiment/
├── results/screening01/records/direct/*.json      ──┐
├── results/screening01/records/mediated/*.json      │  Generation records
├── results/screening01/generated/direct/.../*.py    │  + artifact paths
├── results/screening01/generated/mediated/.../*.py  │
├── results/screening01/records/evaluation/*.json    ──┤  orcheval scores
                                                       │
                    ┌──────────────────────────────────┘
                    ▼
    01_run_pisces_evaluation.py
                    │
                    ▼
    results/screening01/pisces_reports/{direct,mediated}/*.json
    results/screening01/records/pisces/*.json
                    │
                    ▼
    02_aggregate_results.py
                    │
                    ▼
    results/screening01/pisces_metrics_flat.csv
                    │
                    ▼
    03_merge_with_orcheval.py
                    │
                    ▼
    results/screening01/full_dataset.csv
                    │
                    ▼
    04_statistical_analysis.py  +  05_plot_results.py
                    │
                    ▼
    results/screening01/analysis/  (tables, figures, report)
```

---

## 6. Statistical Analysis Plan

### 6.1 Primary Analysis: Matched-Pairs Comparison

For each sustainability metric $Y$ and each matched pair $i$ (same model, pipeline, target):

- $D_i = Y_i^{\text{OPOS}} - Y_i^{\text{direct}}$
- Test $H_0: \mu_D = 0$ using paired t-test (or Wilcoxon if normality violated)
- Report mean difference, 95% CI, Cohen's $d$, and $p$-value
- Apply Benjamini-Hochberg correction across all metrics

### 6.2 Effect Size Interpretation

| Cohen's d | Interpretation |
|-----------|---------------|
| \|d\| < 0.2 | Negligible |
| 0.2 ≤ \|d\| < 0.5 | Small |
| 0.5 ≤ \|d\| < 0.8 | Medium |
| \|d\| ≥ 0.8 | Large |

### 6.3 Subgroup Analyses

- By orchestrator (Airflow vs. Prefect vs. Dagster)
- By pipeline complexity (simple vs. medium vs. complex)
- By model size (small: <20B, medium: 20-100B, large: >100B)

### 6.4 Mediation Analysis

Model specification (for each sustainability metric $S$):

1. **Path a**: Route → Mediator (logistic/linear regression depending on mediator type)
2. **Path b**: Mediator → Sustainability (controlling for route)
3. **Path c'**: Route → Sustainability (controlling for mediator) — direct effect
4. **Indirect effect**: $a \times b$ with bootstrapped 95% CI (10,000 resamples)

Mediators tested:
- `passed_executable` (binary) — does executability mediate sustainability?
- `static_score` (continuous) — does static code quality mediate?
- `compliance_score` (continuous) — does platform compliance mediate?
- `combined_score` (continuous) — does overall orcheval score mediate?

### 6.5 Trade-off Analysis

For each matched pair:
- `generation_carbon_delta = (tokens_OPOS - tokens_direct) × carbon_intensity_per_token`
- `runtime_carbon_delta_per_run = runtime_emissions_OPOS - runtime_emissions_direct`
- `break_even_runs = generation_carbon_delta / |runtime_carbon_delta_per_run|`

Aggregate across all pairs to estimate median break-even with CI.

---

## 7. Threats to Validity

| Threat | Mitigation |
|--------|------------|
| **Selection bias**: Only artifacts that parse/import can enter runtime energy measurement | Report selection explicitly; use static heuristics as universal baseline |
| **Measurement noise**: Short-duration energy measurements on local hardware are noisy | Use deterministic fuzz_fill with seeded data; report confidence intervals |
| **Construct validity**: Does "fuzz_fill energy" truly represent operational sustainability? | PISCES labels evidence tiers explicitly; do not overclaim |
| **External validity**: Screening used only 3 pipelines and 1 replicate | Frame as screening study; note limits to generalizability |
| **Model version drift**: DeepInfra models may be updated between generation and now | Record model snapshot metadata from generation records |
| **Researcher bias**: Analysis choices may influence results | Pre-register hypotheses and analysis plan (this document) |
| **Carbon intensity assumption**: Using ITA grid intensity may not reflect actual deployment | Sensitivity analysis with multiple country ISO codes |

---

## 8. Expected Outcomes and Contribution

### If hypotheses are supported:
- OPOS mediation improves sustainability *in addition* to executability and code quality
- The structural constraints of OPOS (explicit tasks, edges, IO contracts) produce inherently greener code
- The higher generation cost is amortized within realistic annual run counts
- **Contribution**: First evidence that representation-mediated code generation has sustainability benefits, adding a new dimension to the OPOS value proposition

### If null results:
- Sustainability is not automatically improved by structured mediation
- Code quality and sustainability may be orthogonal concerns
- Runtime energy is dominated by factors outside the representation's control (orchestrator internals, specific libraries)
- **Contribution**: Important negative result that bounds the claims of mediated generation; motivates future work on sustainability-aware representations

### In all cases:
- The experiment operationalizes $\Omega_{\tau}(a)$ from Chapter 9 on real generated artifacts
- It validates PISCES as a research instrument for sustainability assessment
- It provides a template for sustainability-aware evaluation of LLM-generated infrastructure code

---

## 9. References

- PISCES: `pip install pisces` — sustainability evaluation suite (this thesis, Ch09)
- orcheval: executability evaluation framework (this thesis, Ch09)
- pipeline-codegen: OPOS-mediated code generation (this thesis, Ch06–Ch08)
- spec-matters: direct LLM code generation harness (this thesis, Ch10)

---

## 10. Reproducibility Checklist

- [x] All generated artifacts frozen in `ch10_code_generation_experiment/results/screening01/generated/`
- [x] Generation records include model snapshots, timestamps, and token usage
- [x] PISCES v0.1.0 available at `/Users/abubakarialidu/PISCES`
- [x] Analysis plan pre-registered in this document
- [ ] All scripts run deterministically with fixed seeds
- [ ] PISCES reports archived with schema version
- [ ] Full dataset CSV published alongside thesis
