# Daily Sales Report Pipeline

Pipeline Summary:
- Pipeline ID: synthetic-generator-v2__synthetic_linear_01_report_generation.py
- Name: daily_sales_report
- Purpose: Query daily sales from PostgreSQL, transform results into CSV, generate a PDF chart, and email both artifacts to management.
- Execution model: batch
- Topology pattern: linear
- Business domain: sales
- Notes: This case is a compact linear reporting pipeline with both data and presentation artifacts.

Control Flow:
- Entry points:
  - query_sales_data
- Dependencies:
  - query_sales_data -> transform_to_csv
  - transform_to_csv -> generate_pdf_chart
  - generate_pdf_chart -> email_sales_report

Operational Context:
- Schedule type: cron
- Schedule expression: @daily
- Start date: 2024-01-01
- Catchup/backfill: false
- Retries/default retry policy: observed executable tasks use `retries=2` and `retry_delay=PT5M`

External Systems:
- database: PostgreSQL (`postgres_default`)
- email: email delivery service

Data Artifacts / Interfaces:
- table: `sales` (source sales table)
- query_results: `daily_sales_query_results` (query output rows)
- file: `/tmp/sales_report.csv` (CSV sales report)
- file: `/tmp/sales_chart.pdf` (PDF chart artifact)
- notification: `management_email_sent` (email delivery confirmation)

Pipeline Steps:
1. query_sales_data — query_sales_data
  - Objective: Query the daily sales data from PostgreSQL.
  - Mechanism: sql_query
  - Inputs: `sales`
  - Outputs: `daily_sales_query_results`
  - Parameters: observed SQL query over `sales` filtered by `{{ ds }}`
  - Integration refs: PostgreSQL
  - Failure handling: retries=2, retry_delay=PT5M
2. transform_to_csv — transform_to_csv
  - Objective: Transform the query results into CSV format.
  - Mechanism: python_callable
  - Inputs: `daily_sales_query_results`
  - Outputs: `/tmp/sales_report.csv`
  - Parameters: none observed
  - Integration refs: none observed
  - Failure handling: retries=2, retry_delay=PT5M
3. generate_pdf_chart — generate_pdf_chart
  - Objective: Generate a PDF chart from the sales CSV.
  - Mechanism: python_callable
  - Inputs: `/tmp/sales_report.csv`
  - Outputs: `/tmp/sales_chart.pdf`
  - Parameters: none observed
  - Integration refs: none observed
  - Failure handling: retries=2, retry_delay=PT5M
4. email_sales_report — email_sales_report
  - Objective: Email the daily sales report artifacts to management.
  - Mechanism: notification
  - Inputs: `/tmp/sales_report.csv`, `/tmp/sales_chart.pdf`
  - Outputs: `management_email_sent`
  - Parameters: `to=management@company.com`, `subject=Daily Sales Report - {{ ds }}`
  - Integration refs: email service
  - Failure handling: retries=2, retry_delay=PT5M

Assumptions / Unknowns:
- The chart-generation library and exact email HTML template should be treated as executor details, not reconstructed business semantics.
- Timezone, credentials, and resource settings are unknown.
