# Regulatory Report Router

Pipeline Summary:
- Pipeline ID: synthetic-generator-v2__synthetic_branch_merge_03_regulatory_report_router.py
- Name: regulatory_report_router
- Purpose: Read a financial transaction CSV batch, route transactions by account type to FATCA or IRS reporting, and archive the resulting reports.
- Execution model: batch
- Topology pattern: branch_merge
- Business domain: finance
- Notes: This case preserves a domain-specific branch decision with two regulatory-reporting destinations and one shared archive step.

Control Flow:
- Entry points:
  - read_csv
- Dependencies:
  - read_csv -> account_check
  - account_check -> route_to_fatca
  - account_check -> route_to_irs
  - route_to_fatca -> archive_reports
  - route_to_irs -> archive_reports

Operational Context:
- Schedule type: cron
- Schedule expression: @daily
- Start date: 2024-01-01
- Catchup/backfill: false
- Retries/default retry policy: observed executable tasks use `retries=2` and `retry_delay=PT5M`

External Systems:
- filesystem: CSV file storage
- other: FATCA regulatory reporting system
- other: IRS regulatory reporting system
- object_storage: secure archive location

Data Artifacts / Interfaces:
- file: `financial transaction CSV file` (input transaction file with transaction and account-type fields)
- data: `csv_data_processed` (processed CSV content)
- control: `routing_decision` (branch decision based on account type)
- report: `fatca_report_generated` (generated FATCA report)
- report: `irs_report_generated` (generated IRS report)
- archive: `reports_archived` (archive completion artifact)

Pipeline Steps:
1. read_csv — read_csv
  - Objective: Read the financial transaction CSV file.
  - Mechanism: python_callable
  - Inputs: `financial transaction CSV file`
  - Outputs: `csv_data_processed`
  - Parameters: none observed
  - Integration refs: filesystem
  - Failure handling: retries=2, retry_delay=PT5M
2. account_check — account_check
  - Objective: Determine routing based on the transaction account type.
  - Mechanism: python_callable
  - Inputs: `csv_data_processed`
  - Outputs: `routing_decision`
  - Parameters: domestic vs international routing logic unspecified
  - Integration refs: none observed
  - Failure handling: retries=2, retry_delay=PT5M
3. route_to_fatca — route_to_fatca
  - Objective: Produce FATCA reports for international accounts.
  - Mechanism: python_callable
  - Inputs: `csv_data_processed`
  - Outputs: `fatca_report_generated`
  - Parameters: none observed
  - Integration refs: FATCA regulatory system
  - Failure handling: retries=2, retry_delay=PT5M
4. route_to_irs — route_to_irs
  - Objective: Produce IRS reports for domestic accounts.
  - Mechanism: python_callable
  - Inputs: `csv_data_processed`
  - Outputs: `irs_report_generated`
  - Parameters: none observed
  - Integration refs: IRS regulatory system
  - Failure handling: retries=2, retry_delay=PT5M
5. archive_reports — archive_reports
  - Objective: Archive all generated regulatory reports.
  - Mechanism: python_callable
  - Inputs: `fatca_report_generated`, `irs_report_generated`
  - Outputs: `reports_archived`
  - Parameters: none observed
  - Integration refs: object storage
  - Failure handling: retries=2, retry_delay=PT5M

Assumptions / Unknowns:
- The router behavior is conceptually specified but not formalized as a concrete branch expression.
- The archive target has no explicit bucket or path in the evidence.
- Timezone, secret references, and report-retention policy are unknown.
