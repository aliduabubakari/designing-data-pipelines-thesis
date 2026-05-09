# File Arrival Watcher

Pipeline Summary:
- Pipeline ID: synthetic-generator-v2__synthetic_sensor_gated_01_file_arrival_watcher.py
- Name: file_arrival_watcher
- Purpose: Wait for a dated transaction file to arrive, validate its schema, and load the validated data into PostgreSQL.
- Execution model: batch
- Topology pattern: sensor_gated
- Notes: This case is file-triggered rather than workflow-triggered and preserves a templated path in the gate step.

Control Flow:
- Entry points:
  - wait_for_file
- Dependencies:
  - wait_for_file -> validate_schema
  - validate_schema -> load_db

Operational Context:
- Schedule type: cron
- Schedule expression: @daily
- Start date: 2024-01-01
- Catchup/backfill: false
- Retries/default retry policy: observed executable tasks use `retries=2` and `retry_delay=PT5M`

External Systems:
- filesystem: incoming transactions directory
- database: PostgreSQL at `localhost:5432`

Data Artifacts / Interfaces:
- file: `/data/incoming/transactions_{{ ds_nodash }}.csv` (dated incoming transaction file)
- validation_result: `schema_validation_result` (schema validation outcome)
- table: `public.transactions` (target PostgreSQL table)

Pipeline Steps:
1. wait_for_file — wait_for_file
  - Objective: Wait for the dated transaction file to appear.
  - Mechanism: wait_poll
  - Inputs: `/data/incoming/transactions_{{ ds_nodash }}.csv`
  - Outputs: `/data/incoming/transactions_{{ ds_nodash }}.csv`
  - Parameters: `poke_interval=30`, `timeout=86400`, `mode=poke`
  - Integration refs: filesystem
  - Failure handling: retries=2, retry_delay=PT5M
2. validate_schema — validate_schema
  - Objective: Validate the schema of the incoming transaction file.
  - Mechanism: python_callable
  - Inputs: `/data/incoming/transactions_{{ ds_nodash }}.csv`
  - Outputs: `schema_validation_result`
  - Parameters: validation rules unspecified
  - Integration refs: none observed
  - Failure handling: retries=2, retry_delay=PT5M
3. load_db — load_db
  - Objective: Load validated transaction data into PostgreSQL.
  - Mechanism: python_callable
  - Inputs: `/data/incoming/transactions_{{ ds_nodash }}.csv`
  - Outputs: `public.transactions`
  - Parameters: load mode unspecified
  - Integration refs: PostgreSQL
  - Failure handling: retries=2, retry_delay=PT5M

Assumptions / Unknowns:
- The validation rule set and load strategy are not specified.
- The evidence names PostgreSQL but does not provide credential or schema-management details.
- Timezone and resource settings are unknown.
