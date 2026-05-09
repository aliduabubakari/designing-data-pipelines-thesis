# Corpus01 Error Analysis

## Overview

The `corpus01` run now reaches valid `PipeSpec` and valid `OPOS` for all 18 scored cases. The remaining evaluation signal comes from preservation mismatches against the manually curated gold annotations rather than from runtime or schema failures.

The main macro results are:

- task/component preservation F1: `87.46`
- edge preservation F1: `94.44`
- I/O preservation F1: `89.28`
- integration preservation F1: `71.78`

The most useful interpretation is that control-flow structure is preserved more reliably than integration semantics and gold-label taxonomy choices.

## Outlier Cases

### 1. Government Data Integration (`M4TTRX__data-eng-project__global_dag.py`)

Observed scores:

- task F1: `8.3`
- edge F1: `0.0`
- I/O F1: `4.5`
- integration F1: `0.0`

Primary cause:

- This is not a simple extraction collapse. The predicted representation preserves much of the underlying operational content, but it normalizes nested stage names differently from the gold reference.
- The gold annotation retains explicit group-prefixed identifiers such as `ingestion_pipeline_*` and `staging_pipeline_*`, whereas the generated representation flattens or renames the same structures as `ingestion_*` and `staging_*`.
- Because the scorer currently matches exact `(id, category, executor)` and exact edge endpoints, naming drift at the nested-group boundary causes broad metric failure even when the underlying subgraph is similar.

Implication:

- This case should be discussed as a representation-alignment issue for nested orchestration structure, not as evidence that the model failed to recover any meaningful workflow semantics.

### 2. Fraud Detection Triage (`synthetic-generator-v2__synthetic_branch_merge_01_fraud_detection_triage.py`)

Observed scores:

- task F1: `0.0`
- edge F1: `100.0`
- I/O F1: `100.0`
- integration F1: `0.0`

Primary cause:

- The model recovered the branch structure and I/O correctly.
- The mismatch comes from task categorization and integration labeling rather than control-flow loss.
- The gold annotation treats `analyze_transactions` as `QualityCheck`, routing steps as `Custom`, and the notification step as `Notifier/custom`.
- The predicted representation instead labels them as `Extractor`, `Transformer`, and `Notifier/python`, respectively.
- Integration mismatch is also mostly naming granularity: the gold reference declares both filesystem and notification-service integrations, while the prediction collapses this to a smaller filesystem-only view.

Implication:

- This case is useful evidence that exact component taxonomy remains sensitive even when the graph itself is preserved perfectly.

### 3. Healthcare Claims Processing (`synthetic-generator-v2__synthetic_staged_etl_00_healthcare_claims_processing.py`)

Observed scores:

- task F1: `100.0`
- edge F1: `100.0`
- I/O F1: `40.0`
- integration F1: `0.0`

Primary cause:

- The task graph is preserved exactly.
- The main mismatch is representational detail in intermediate data format and integration naming.
- The gold annotation models intermediate artifacts as JSON-like objects and uses explicit domain-facing integration ids such as `analytics_warehouse`, `bi_tools`, and `csv_filesystem`.
- The prediction instead emits parquet-oriented object formats and generic integration identifiers like `db_conn`, `bi_conn`, and `fs_conn`.

Implication:

- This case demonstrates that strong control-flow preservation can coexist with weaker semantic grounding for artifact format and external-system identity.

### 4. Containerized Semantic Enrichment (`synthetic_docker_pipeline_01_intertwino`)

Observed scores:

- task F1: `100.0`
- edge F1: `100.0`
- I/O F1: `100.0`
- integration F1: `54.5`

Primary cause:

- The workflow structure and task content are preserved well.
- The integration mismatch is primarily one of abstraction level.
- The gold reference keeps separate identifiers such as `docker_runtime`, `column_ext_api`, and `filesystem_data`.
- The prediction collapses some of these into broader connections such as `shared_fs` and `column_extension_api`.

Implication:

- This is a good example of partial semantic preservation: the model captured the existence of integrations, but not always the same decomposition as the gold annotation.

### 5. Multi-Region E-Commerce Analytics (`synthetic-generator-v2__synthetic_fan_out_fan_in_00_multi_region_e_commerce_analytics.py`)

Observed scores:

- task F1: `100.0`
- edge F1: `100.0`
- I/O F1: `87.8`
- integration F1: `0.0`

Primary cause:

- Start/end artifact modeling differs between gold and prediction.
- The predicted representation adds file-based start/end artifacts where the gold reference models abstract orchestration objects.
- Integration mismatch is again largely naming and consolidation: the prediction collapses some domain-specific integration names into broader shared identifiers.

### 6. Database Partition Check (`synthetic-generator-v2__synthetic_sensor_gated_02_database_partition_check.py`)

Observed scores:

- task F1: `75.0`
- edge F1: `100.0`
- I/O F1: `87.5`
- integration F1: `66.7`

Primary cause:

- The sensor step is recovered, but with a different executor-category interpretation.
- The gold reference models the wait step as a SQL-based sensor and includes an explicit warehouse output integration.
- The prediction models the sensor more generically as a Python-based signal-emitting step with fewer declared integrations.

Implication:

- Sensor semantics are preserved at the graph level, but operational interpretation still varies.

## Overall Interpretation

The low-scoring cases cluster around three recurrent causes:

1. exact identifier mismatch for nested or grouped structures;
2. category and executor taxonomy drift;
3. integration naming and abstraction mismatch.

These are qualitatively different from edge-preservation failures. In `corpus01`, dependency structure is usually recovered even when representational classification details diverge from the gold reference.

## Recommendation For Chapter 6

When writing up the 18-case corpus slice, emphasize:

- strong edge preservation as evidence that pipeline dependency structure is robustly captured;
- generally strong task and I/O preservation with a few taxonomy-sensitive outliers;
- integration preservation as the weakest dimension and the main area where canonical naming discipline matters most;
- one special caveat for the government pipeline, where nested-stage naming differences depress exact-match metrics more than the underlying semantic similarity would suggest.
