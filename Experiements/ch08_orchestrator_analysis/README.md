# Chapter 8 Orchestrator Analysis

This workspace supports the empirical companion analysis for Chapter 8,
`Orchestrators, Execution Models, and Target Artifacts`.

The goal is not to turn Chapter 8 into a second literature review or a full
benchmark chapter. Instead, the analysis provides a small set of ecosystem
signals that make the orchestrator discussion more concrete:

- release cadence and version churn
- relative package exposure over time
- compact figures that can be cited in the chapter

The current analysis focuses on the Python-first orchestrators:

- Apache Airflow
- Prefect
- Dagster

Kestra is still discussed in Chapter 8 as the declarative counterpoint, but it
is not forced into the same release/PyPI comparisons because those signals are
not directly comparable in the same way.

## Source Scripts

The workspace wraps and reuses scripts from:

- `/Users/abubakarialidu/spec-matters/Further_analysis/release_frequency.py`
- `/Users/abubakarialidu/spec-matters/Further_analysis/orchestrator_pypi_stats.py`

## Recommended Outputs

The most useful Chapter 8 figures are:

1. release cadence comparison
2. monthly release activity timeline
3. daily PyPI exposure timeline

By default, the release analysis uses stable releases only. This makes the
comparison easier to interpret in the thesis because heavy pre-release activity
can otherwise dominate the raw cadence numbers, especially for fast-moving
frameworks.

These figures help support claims such as:

- Airflow is strongly scheduler-centered and mature, but operationally heavy.
- Prefect has a flow-native developer experience and evolving deployment model.
- Dagster shows strong structural emphasis through jobs/assets/resources.
- Python-first orchestrators evolve quickly enough that executability should be
  treated as version-sensitive.

## Run

```bash
cd "/Users/abubakarialidu/Desktop/Plan for thesis/Experiements/ch08_orchestrator_analysis"
python3 scripts/01_collect_orchestrator_signals.py --run-id run01
python3 scripts/02_plot_orchestrator_signals.py --run-id run01
```

If you explicitly want pre-releases included:

```bash
python3 scripts/01_collect_orchestrator_signals.py --run-id run01 --include-prerelease
```

## Outputs

Each run is written under:

- `/Users/abubakarialidu/Desktop/Plan for thesis/Experiements/ch08_orchestrator_analysis/results/<run-id>/`

Important artifacts:

- `manifest.json`
- `figures/release_cadence.svg`
- `figures/monthly_release_activity.svg`
- `figures/pypi_exposure.svg`
- `chapter8_findings.md`
