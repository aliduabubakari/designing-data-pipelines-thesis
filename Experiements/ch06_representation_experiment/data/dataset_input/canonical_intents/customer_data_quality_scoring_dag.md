# Customer Data Quality Scoring Pipeline

Pipeline Summary:
- Pipeline ID: customer_data_quality_scoring_dag
- Name: customer_dq_scoring_pipeline
- Purpose: Generate synthetic customer data, clean it, compute data-quality scores, engineer features, and save final outputs plus a quality report.
- Execution model: batch
- Topology pattern: fan_out_fan_in
- Business domain: data_quality
- Notes: This case contains one exploratory side branch and one true fan-out/fan-in pair over the cleaned dataset.

Control Flow:
- Entry points:
  - generate_synthetic_data
- Dependencies:
  - generate_synthetic_data -> explore_raw_data
  - generate_synthetic_data -> clean_data
  - clean_data -> calculate_quality_score
  - clean_data -> feature_engineering
  - calculate_quality_score -> save_and_report
  - feature_engineering -> save_and_report

Operational Context:
- Schedule type: unknown
- Schedule expression: unknown
- Catchup/backfill: unknown
- Retries/default retry policy: observed executable tasks use `retries=1`

External Systems:
- filesystem: temporary processing directory `/tmp/airflow_dq_processing`

Data Artifacts / Interfaces:
- file: `/tmp/airflow_dq_processing/raw_customers.parquet` (generated raw customer data)
- file: `/tmp/airflow_dq_processing/cleaned_customers.parquet` (cleaned customer data)
- data: `dq_scores` (computed data-quality scores)
- file: `/tmp/airflow_dq_processing/final_customers.parquet` (feature-enriched customer data)
- file: `/tmp/airflow_dq_processing/cleaned_customers_*.csv` (CSV export)
- file: `/tmp/airflow_dq_processing/dq_report_*.json` (quality report)

Pipeline Steps:
1. generate_synthetic_data — generate_synthetic_data
  - Objective: Generate synthetic customer records.
  - Mechanism: python_callable
  - Inputs: none observed
  - Outputs: `/tmp/airflow_dq_processing/raw_customers.parquet`
  - Parameters: `num_rows=3500`
  - Integration refs: filesystem
  - Failure handling: retries=1, retry_delay=5 minutes
2. explore_raw_data — explore_raw_data
  - Objective: Perform exploratory analysis on the raw customer data.
  - Mechanism: python_callable
  - Inputs: `/tmp/airflow_dq_processing/raw_customers.parquet`
  - Outputs: none observed
  - Parameters: none observed
  - Integration refs: none observed
  - Failure handling: retries=1, retry_delay=5 minutes
3. clean_data — clean_data
  - Objective: Clean and standardize the raw customer dataset.
  - Mechanism: python_callable
  - Inputs: `/tmp/airflow_dq_processing/raw_customers.parquet`
  - Outputs: `/tmp/airflow_dq_processing/cleaned_customers.parquet`
  - Parameters: none observed
  - Integration refs: filesystem
  - Failure handling: retries=1, retry_delay=5 minutes
4. calculate_quality_score — calculate_quality_score
  - Objective: Compute completeness, validity, and consistency scores for the cleaned data.
  - Mechanism: python_callable
  - Inputs: `/tmp/airflow_dq_processing/cleaned_customers.parquet`
  - Outputs: `dq_scores`
  - Parameters: scoring rubric not fully specified
  - Integration refs: none observed
  - Failure handling: retries=1, retry_delay=5 minutes
5. feature_engineering — feature_engineering
  - Objective: Derive additional customer features from the cleaned data.
  - Mechanism: python_callable
  - Inputs: `/tmp/airflow_dq_processing/cleaned_customers.parquet`
  - Outputs: `/tmp/airflow_dq_processing/final_customers.parquet`
  - Parameters: engineered feature set unspecified
  - Integration refs: filesystem
  - Failure handling: retries=1, retry_delay=5 minutes
6. save_and_report — save_and_report
  - Objective: Save final outputs and produce a data-quality report.
  - Mechanism: python_callable
  - Inputs: `dq_scores`, `/tmp/airflow_dq_processing/final_customers.parquet`
  - Outputs: `/tmp/airflow_dq_processing/cleaned_customers_*.csv`, `/tmp/airflow_dq_processing/dq_report_*.json`
  - Parameters: none observed
  - Integration refs: filesystem
  - Failure handling: retries=1, retry_delay=5 minutes

Assumptions / Unknowns:
- The exploration step may be observational only and may not produce a durable artifact.
- The schedule is not clearly specified in the available evidence.
- Timezone, secret references, and resource settings are unknown.
