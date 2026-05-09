# Chapter 10 Experiment Protocol

## Purpose

This experiment studies whether representation-mediated generation improves code quality and first-pass executability relative to direct text-to-code generation.

The experiment is organized around two generation routes:

1. `Direct`
   `Canonical intent text -> target code`
2. `Mediated`
   `Canonical intent -> PipeSpec -> OPOS -> target code`

The main Chapter 10 comparison isolates the code-generation stage by using validated `OPOS` as the mediated input contract. A smaller end-to-end mediated study can later include `text -> PipeSpec -> OPOS -> code`.

## Core Hypotheses

- `H1`
  `OPOS`-mediated generation improves first-pass executability over direct text-to-code generation.
- `H2`
  `OPOS`-mediated generation improves platform compliance and loadability even when direct prompting is strengthened.
- `H3`
  The uplift from mediation is larger for smaller open-source models than for stronger frontier models.
- `H4`
  The mediated route reduces variance across orchestrators because graph structure and task semantics are stabilized before target emission.

## Factors

- `Generation route`
  - `direct_plain`
  - `direct_taxonomy_guided`
  - `opos_template`
  - `opos_llm_assisted`
- `Target`
  - `airflow`
  - `prefect`
  - `dagster`
  - `kestra` for portability extension
- `Model`
  Selected from live DeepInfra discovery, stratified by family, scale, and architecture style.
- `Pipeline`
  The 40-pipeline corpus from Chapter 6.
- `Replicate`
  No-repair first-pass attempts.

## Outcome Variables

Primary:

- `FirstPassExecRate`
  The proportion of artifacts for which the execution gate `X_tau(a)=1`.

Secondary:

- static adequacy `SAT(a)`
- platform compliance `PCT_tau(a)`
- runtime success from `Gamma_tau(a)`
- sustainability evidence from `Omega_tau(a)`
- failure-family distribution

## Why the Study Uses a Screening Phase

DeepInfra hosts a large and changing model catalog. To avoid an arbitrary model list, the experiment proceeds in two stages:

1. `Screening phase`
   All currently surfaced eligible DeepInfra text-generation models are run on a small benchmark slice.
2. `Core phase`
   A stratified subset is selected from screening so the final study includes:
   - multiple families
   - multiple scales
   - dense and MoE architectures

## Current Direct Baselines

The current direct baselines come from `/Users/abubakarialidu/spec-matters/scripts`:

- `direct_plain`
  `direct_prompting_non_reasoning.py`
- `direct_taxonomy_guided`
  `direct_prompting_non_reasoning_with_error_v1.py`

These currently support the three Python-first orchestrators:

- Airflow
- Prefect
- Dagster

Kestra is treated as a mediated portability extension unless a direct declarative baseline is added later.

## Current Mediated Baselines

The mediated route uses `/Users/abubakarialidu/pipeline-codegen`:

- `opos_template`
  deterministic `OPOS -> Target IR -> Renderer -> Verifier`
- `opos_llm_assisted`
  bounded LLM assistance applied after deterministic mapping

## Evaluation Harness

Executability evaluation uses `/Users/abubakarialidu/orcheval`.

Key measured layers:

- static adequacy
- import/load smoke
- platform compliance
- controlled execution
- sustainability-aware observation

## Planned Figures

- first-pass executability by method
- model-by-target uplift heatmap
- small-model vs large-model uplift
- failure-family stacked bars
- target comparison across Airflow, Prefect, Dagster

