# Multi-Region E-Commerce Analytics Pipeline

Pipeline Summary:
- Pipeline ID: synthetic-generator-v2__synthetic_fan_out_fan_in_00_multi_region_e_commerce_analytics.py
- Name: multi_region_ecommerce_analytics
- Purpose: Ingest regional sales data in parallel, convert each region to USD, aggregate all converted datasets, and emit one global revenue report.
- Execution model: batch
- Topology pattern: fan_out_fan_in
- Business domain: ecommerce
- Notes: This is a parameterized parallel-ingestion case with explicit start and end markers around the main analytical graph.

Control Flow:
- Entry points:
  - start_pipeline
- Dependencies:
  - start_pipeline -> ingest_us_east
  - start_pipeline -> ingest_us_west
  - start_pipeline -> ingest_eu
  - start_pipeline -> ingest_apac
  - ingest_us_east -> convert_currency_us_east
  - ingest_us_west -> convert_currency_us_west
  - ingest_eu -> convert_currency_eu
  - ingest_apac -> convert_currency_apac
  - convert_currency_us_east -> aggregate_global_revenue
  - convert_currency_us_west -> aggregate_global_revenue
  - convert_currency_eu -> aggregate_global_revenue
  - convert_currency_apac -> aggregate_global_revenue
  - aggregate_global_revenue -> end_pipeline

Operational Context:
- Schedule type: cron
- Schedule expression: @daily
- Catchup/backfill: false
- Retries/default retry policy: observed executable tasks use `retries=2` and `retry_delay=PT5M`

External Systems:
- database: regional_sales_databases

Data Artifacts / Interfaces:
- file: `sales_data_US-East` (US-East regional extract)
- file: `sales_data_US-West` (US-West regional extract)
- file: `sales_data_EU` (EU regional extract)
- file: `sales_data_APAC` (APAC regional extract)
- file: `converted_data_US-East` (USD-normalized US-East data)
- file: `converted_data_US-West` (USD-normalized US-West data)
- file: `converted_data_EU` (USD-normalized EU data)
- file: `converted_data_APAC` (USD-normalized APAC data)
- file: `global_revenue_report_{date}.csv` (final aggregated report)

Pipeline Steps:
1. start_pipeline — start_pipeline
  - Objective: Mark the start of pipeline execution.
  - Mechanism: unknown
  - Inputs: none
  - Outputs: control start signal implied
  - Parameters: none observed
  - Integration refs: none
  - Failure handling: none observed
2. ingest_us_east — ingest_us_east
  - Objective: Ingest sales data for the US-East region.
  - Mechanism: python_callable
  - Inputs: regional sales database for `US-East`
  - Outputs: `sales_data_US-East`
  - Parameters: `region=US-East`
  - Integration refs: regional_sales_databases
  - Failure handling: retries=2, retry_delay=PT5M
3. ingest_us_west — ingest_us_west
  - Objective: Ingest sales data for the US-West region.
  - Mechanism: python_callable
  - Inputs: regional sales database for `US-West`
  - Outputs: `sales_data_US-West`
  - Parameters: `region=US-West`
  - Integration refs: regional_sales_databases
  - Failure handling: retries=2, retry_delay=PT5M
4. ingest_eu — ingest_eu
  - Objective: Ingest sales data for the EU region.
  - Mechanism: python_callable
  - Inputs: regional sales database for `EU`
  - Outputs: `sales_data_EU`
  - Parameters: `region=EU`
  - Integration refs: regional_sales_databases
  - Failure handling: retries=2, retry_delay=PT5M
5. ingest_apac — ingest_apac
  - Objective: Ingest sales data for the APAC region.
  - Mechanism: python_callable
  - Inputs: regional sales database for `APAC`
  - Outputs: `sales_data_APAC`
  - Parameters: `region=APAC`
  - Integration refs: regional_sales_databases
  - Failure handling: retries=2, retry_delay=PT5M
6. convert_currency_us_east — convert_currency_us_east
  - Objective: Convert US-East sales data to USD.
  - Mechanism: python_callable
  - Inputs: `sales_data_US-East`
  - Outputs: `converted_data_US-East`
  - Parameters: `region=US-East`
  - Integration refs: none observed
  - Failure handling: retries=2, retry_delay=PT5M
7. convert_currency_us_west — convert_currency_us_west
  - Objective: Convert US-West sales data to USD.
  - Mechanism: python_callable
  - Inputs: `sales_data_US-West`
  - Outputs: `converted_data_US-West`
  - Parameters: `region=US-West`
  - Integration refs: none observed
  - Failure handling: retries=2, retry_delay=PT5M
8. convert_currency_eu — convert_currency_eu
  - Objective: Convert EU sales data to USD.
  - Mechanism: python_callable
  - Inputs: `sales_data_EU`
  - Outputs: `converted_data_EU`
  - Parameters: `region=EU`
  - Integration refs: none observed
  - Failure handling: retries=2, retry_delay=PT5M
9. convert_currency_apac — convert_currency_apac
  - Objective: Convert APAC sales data to USD.
  - Mechanism: python_callable
  - Inputs: `sales_data_APAC`
  - Outputs: `converted_data_APAC`
  - Parameters: `region=APAC`
  - Integration refs: none observed
  - Failure handling: retries=2, retry_delay=PT5M
10. aggregate_global_revenue — aggregate_global_revenue
  - Objective: Aggregate all converted regional datasets into one global report.
  - Mechanism: python_callable
  - Inputs: `converted_data_US-East`, `converted_data_US-West`, `converted_data_EU`, `converted_data_APAC`
  - Outputs: `global_revenue_report_{date}.csv`
  - Parameters: none observed
  - Integration refs: none observed
  - Failure handling: retries=2, retry_delay=PT5M
11. end_pipeline — end_pipeline
  - Objective: Mark the end of pipeline execution.
  - Mechanism: unknown
  - Inputs: `global_revenue_report_{date}.csv`
  - Outputs: none observed
  - Parameters: none observed
  - Integration refs: none
  - Failure handling: none observed

Assumptions / Unknowns:
- Start date observed in the structured evidence is `2024-01-01`.
- The concrete mechanism for the start and end markers is unknown.
- Timezone, secret references, environment variables, and resource settings are unknown.
