# Upstream ETL Dependency

Pipeline Summary:
- Pipeline ID: synthetic-generator-v2__synthetic_sensor_gated_00_upstream_etl_dependency.py
- Name: executive_sales_dashboard
- Purpose: Wait for an upstream daily sales aggregation workflow, then load its output and generate an executive dashboard.
- Execution model: batch
- Topology pattern: sensor_gated
- Business domain: sales
- Notes: The pipeline consists of a gate step followed by a simple linear reporting flow.

Control Flow:
- Entry points:
  - wait_for_sales_aggregation
- Dependencies:
  - wait_for_sales_aggregation -> load_sales_csv
  - load_sales_csv -> generate_dashboard

Operational Context:
- Schedule type: cron
- Schedule expression: @daily
- Start date: 2024-01-01
- Catchup/backfill: false
- Retries/default retry policy: observed executable tasks use `retries=2` and `retry_delay=PT5M`

External Systems:
- other: external workflow `daily_sales_aggregation`

Data Artifacts / Interfaces:
- control: `external_workflow_completion` (successful upstream completion signal)
- file: `aggregated_sales_csv` (aggregated sales output from the upstream workflow)
- data: `validated_sales_data` (loaded downstream sales dataset)
- report: `executive_dashboard` (generated dashboard artifact)

Pipeline Steps:
1. wait_for_sales_aggregation — wait_for_sales_aggregation
  - Objective: Wait for the upstream daily sales aggregation workflow to finish successfully.
  - Mechanism: wait_poll
  - Inputs: none observed
  - Outputs: `external_workflow_completion`
  - Parameters: `allowed_states=success`, `failed_states=failed,skipped`, `timeout=3600`, `poke_interval=60`
  - Integration refs: external workflow
  - Failure handling: retries=2, retry_delay=PT5M
2. load_sales_csv — load_sales_csv
  - Objective: Load aggregated sales CSV data produced by the upstream workflow.
  - Mechanism: python_callable
  - Inputs: `aggregated_sales_csv`
  - Outputs: `validated_sales_data`
  - Parameters: none observed
  - Integration refs: none observed
  - Failure handling: retries=2, retry_delay=PT5M
3. generate_dashboard — generate_dashboard
  - Objective: Generate an executive dashboard from the validated sales data.
  - Mechanism: python_callable
  - Inputs: `validated_sales_data`
  - Outputs: `executive_dashboard`
  - Parameters: none observed
  - Integration refs: none observed
  - Failure handling: retries=2, retry_delay=PT5M

Assumptions / Unknowns:
- The concrete protocol for interrogating the external workflow is not specified.
- Dashboard publication or delivery destination is not specified.
- Timezone, secrets, and resource settings are unknown.
