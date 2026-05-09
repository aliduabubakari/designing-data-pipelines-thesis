# Chapter 10 Code Generation Experiment

This workspace contains the experiment harness for Chapter 10.

The central comparison is:

- `DirectText -> Target Code -> Executability Evaluation`
- `Canonical Intent -> PipeSpec -> OPOS -> Target Code -> Executability Evaluation`

The main claim under test is that a validated intermediate representation, especially `OPOS`, improves code quality and first-pass executability relative to direct text-to-code generation.

## Workspace Layout

- `configs/`
  Experiment design, targets, and generation-method definitions.
- `docs/`
  Experiment protocol and write-up notes.
- `manifests/`
  Discovered model lists and generated experiment matrices.
- `results/`
  Run outputs, aggregates, and plots.
- `scripts/`
  Reproducible utilities for catalog discovery and matrix construction.

## First Commands

Create or update the local runtime file:

```bash
cd "/Users/abubakarialidu/Desktop/Plan for thesis/Experiements/ch10_code_generation_experiment"
cp .env.example .env
```

The current scripts auto-load `.env` from this workspace, so you do not need to repeatedly export `DEEPINFRA_TOKEN` in the shell.
You can also set `CH10_DEFAULT_GENERATION_TIMEOUT_SECONDS` there to keep long or stuck generation calls from hanging a full batch.

Discover currently surfaced DeepInfra text-generation models:

```bash
cd "/Users/abubakarialidu/Desktop/Plan for thesis/Experiements/ch10_code_generation_experiment"
python3 scripts/01_discover_deepinfra_models.py --run-id run01
```

Build a screening matrix:

```bash
python3 scripts/02_build_experiment_matrix.py --phase screening --run-id screening01
```

Build a core-study matrix:

```bash
python3 scripts/02_build_experiment_matrix.py --phase core --run-id core01
```

Run direct code generation:

```bash
python3 scripts/03_generate_direct.py --phase screening --run-id screening01
```

Run mediated code generation:

```bash
python3 scripts/04_generate_opos_mediated.py --phase screening --run-id screening01
```

Evaluate generated artifacts with `orcheval`:

```bash
python3 scripts/05_run_orcheval.py --run-id screening01
```

## Current Experimental Recommendation

- Screening:
  - all discovered eligible DeepInfra models
  - 3 pilot pipelines
  - targets: Airflow, Prefect, Dagster
  - methods: `direct_plain`, `opos_llm_assisted`
  - 1 replicate

- Core study:
  - stratified subset of models chosen from screening
  - all 40 pipelines
  - targets: Airflow, Prefect, Dagster
  - methods: `direct_plain`, `direct_taxonomy_guided`, `opos_template`, `opos_llm_assisted`
  - 3 replicates

- Portability extension:
  - mediated generation on Kestra
  - optional direct Kestra baseline later
