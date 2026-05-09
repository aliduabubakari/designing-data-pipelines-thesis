# Data Quality Gate Pipeline

Pipeline Summary:
- Pipeline ID: synthetic-generator-v2__synthetic_branch_merge_00_data_quality_gate.py
- Name: data_quality_gate
- Purpose: Ingest a customer CSV batch, assess quality, route the batch either to production loading or quarantine, alert data stewards on the quarantine path, and converge at cleanup.
- Execution model: batch
- Topology pattern: branch_merge
- Business domain: data_quality
- Notes: This case combines one routing decision with both a remediation path and a successful-load path.

Control Flow:
- Entry points:
  - ingest_csv
- Dependencies:
  - ingest_csv -> quality_check
  - quality_check -> production_load
  - quality_check -> quarantine_and_alert
  - quarantine_and_alert -> send_alert_email
  - production_load -> cleanup
  - send_alert_email -> cleanup

Operational Context:
- Schedule type: cron
- Schedule expression: @daily
- Start date: 2024-01-01
- Catchup/backfill: false
- Retries/default retry policy: observed executable tasks use `retries=1` and `retry_delay=PT5M`

External Systems:
- filesystem: raw customer data file source
- email: data-steward notification service

Data Artifacts / Interfaces:
- file: `/data/raw/customers_20240101.csv` (raw customer CSV input)
- data: `ingest_data` (ingested customer records)
- control: `quality_decision` (routing signal based on quality assessment)
- status: `production_load_status` (production load completion status)
- status: `quarantine_status` (quarantine completion status)
- notification: `quality_alert_confirmation` (email-alert confirmation)
- status: `cleanup_status` (cleanup completion status)

Pipeline Steps:
1. ingest_csv — Ingest CSV
  - Objective: Load raw customer CSV data from the source location.
  - Mechanism: python_callable
  - Inputs: `/data/raw/customers_20240101.csv`
  - Outputs: `ingest_data`
  - Parameters: none observed
  - Integration refs: filesystem
  - Failure handling: retries=1, retry_delay=PT5M
2. quality_check — Quality Check
  - Objective: Calculate a data-quality score and produce a routing decision.
  - Mechanism: python_callable
  - Inputs: `ingest_data`
  - Outputs: `quality_decision`
  - Parameters: scoring and threshold logic unspecified
  - Integration refs: none observed
  - Failure handling: retries=1, retry_delay=PT5M
3. production_load — Production Load
  - Objective: Load high-quality records to the production destination.
  - Mechanism: python_callable
  - Inputs: `ingest_data`
  - Outputs: `production_load_status`
  - Parameters: none observed
  - Integration refs: none observed
  - Failure handling: retries=1, retry_delay=PT5M
4. quarantine_and_alert — Quarantine and Alert
  - Objective: Move low-quality records into a quarantine area for follow-up.
  - Mechanism: python_callable
  - Inputs: `ingest_data`
  - Outputs: `quarantine_status`
  - Parameters: none observed
  - Integration refs: none observed
  - Failure handling: retries=1, retry_delay=PT5M
5. send_alert_email — Send Alert Email
  - Objective: Notify data stewards that the batch was quarantined.
  - Mechanism: notification
  - Inputs: `quarantine_status`
  - Outputs: `quality_alert_confirmation`
  - Parameters: `to=data-stewards@company.com`, `subject=Data Quality Alert - Customer Data`
  - Integration refs: email service
  - Failure handling: retries=1, retry_delay=PT5M
6. cleanup — Cleanup
  - Objective: Remove temporary resources after either branch completes.
  - Mechanism: python_callable
  - Inputs: `production_load_status`, `quality_alert_confirmation`
  - Outputs: `cleanup_status`
  - Parameters: none observed
  - Integration refs: none observed
  - Failure handling: retries=1, retry_delay=PT5M

Assumptions / Unknowns:
- The production target and quarantine target are not named as concrete external integrations in the evidence.
- Routing conditions are present conceptually but not formalized as executable expressions.
- Timezone, secret references, and resource settings are unknown.
