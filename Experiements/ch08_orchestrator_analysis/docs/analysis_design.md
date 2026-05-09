# Analysis Design

## Role in the Thesis

This analysis is a companion to Chapter 8, not a standalone results chapter.
It supports the theoretical discussion with lightweight ecosystem evidence.

Use it to strengthen statements about:

- maturity and churn
- version sensitivity of executability
- why target-aware code generation matters
- why declarative and imperative targets should not be collapsed into one model

## Recommended Chapter 8 Uses

### Airflow

Use the graphs to support discussion of:

- long-running maturity
- frequent patching and provider ecosystem pressure
- scheduler-sensitive operational surface

### Prefect

Use the graphs to support discussion of:

- flow-oriented API evolution
- developer-facing ergonomics
- deployment/runtime centricity

### Dagster

Use the graphs to support discussion of:

- fast framework evolution
- stronger constructibility expectations
- assets/jobs/resources as a distinct execution model

### Kestra

Do not force Kestra into the same numeric plots unless a separate comparable
data source is added. Keep Kestra as the declarative counter-example in prose
and code-box illustration.

## Suggested Figures

1. `release_cadence.svg`
   - bar chart of median days between stable releases
   - supports the idea that targets evolve at different rates

2. `monthly_release_activity.svg`
   - time series of monthly releases
   - supports the idea that generated artifacts live in moving ecosystems

3. `pypi_exposure.svg`
   - time series of daily core-package downloads over the retained pypistats window
   - supports the claim that popular orchestrators are socially and technically
     prominent targets for code generation

## Suggested Text Pattern

Use a short paragraph in Chapter 8 rather than a large methods section:

> To complement the architectural comparison, a small ecosystem-signal analysis
> was conducted over the Python-first orchestrators in the target set. Stable
> release cadence and package-exposure trends were used only as contextual
> indicators of platform maturity and drift, not as measures of platform
> quality.

Then interpret the figure in 2--4 sentences.
