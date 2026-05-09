# Supply Chain Shipment ETL

Pipeline Summary:
- Pipeline ID: synthetic-generator-v2__synthetic_staged_etl_01_supply_chain_etl.py
- Name: supply_chain_shipment_etl
- Purpose: Ingest shipment extracts from three vendors, cleanse and normalize them, load the consolidated results into an inventory database, and send a summary notification.
- Execution model: batch
- Topology pattern: staged_etl
- Business domain: supply_chain
- Notes: The extract stage consists of three parallel vendor ingests that fan into one transform stage before a linear load-and-notify tail.

Control Flow:
- Entry points:
  - ingest_vendor_a
  - ingest_vendor_b
  - ingest_vendor_c
- Dependencies:
  - ingest_vendor_a -> cleanse_data
  - ingest_vendor_b -> cleanse_data
  - ingest_vendor_c -> cleanse_data
  - cleanse_data -> load_to_db
  - load_to_db -> send_summary_email

Operational Context:
- Schedule type: cron
- Schedule expression: @daily
- Start date: 2024-01-01
- Catchup/backfill: false
- Retries/default retry policy: observed executable tasks use `retries=2` and `retry_delay=PT5M`

External Systems:
- database: PostgreSQL inventory database
- email: email notification service

Data Artifacts / Interfaces:
- file: `vendor_a_shipments_20240115.csv` (raw vendor A shipment file)
- file: `vendor_b_shipments_20240115.csv` (raw vendor B shipment file)
- file: `vendor_c_shipments_20240115.csv` (raw vendor C shipment file)
- data: `vendor_a_data` (ingested vendor A shipment data)
- data: `vendor_b_data` (ingested vendor B shipment data)
- data: `vendor_c_data` (ingested vendor C shipment data)
- data: `cleansed_shipment_data` (normalized combined shipment data)
- data: `db_load_complete` (database load completion status)
- notification: `summary_email_sent` (summary-notification confirmation)

Pipeline Steps:
1. ingest_vendor_a — ingest_vendor_a
  - Objective: Ingest raw shipment data from vendor A.
  - Mechanism: python_callable
  - Inputs: `vendor_a_shipments_20240115.csv`
  - Outputs: `vendor_a_data`
  - Parameters: none observed
  - Integration refs: none observed
  - Failure handling: retries=2, retry_delay=PT5M
2. ingest_vendor_b — ingest_vendor_b
  - Objective: Ingest raw shipment data from vendor B.
  - Mechanism: python_callable
  - Inputs: `vendor_b_shipments_20240115.csv`
  - Outputs: `vendor_b_data`
  - Parameters: none observed
  - Integration refs: none observed
  - Failure handling: retries=2, retry_delay=PT5M
3. ingest_vendor_c — ingest_vendor_c
  - Objective: Ingest raw shipment data from vendor C.
  - Mechanism: python_callable
  - Inputs: `vendor_c_shipments_20240115.csv`
  - Outputs: `vendor_c_data`
  - Parameters: none observed
  - Integration refs: none observed
  - Failure handling: retries=2, retry_delay=PT5M
4. cleanse_data — cleanse_data
  - Objective: Cleanse, normalize, validate, and enrich the vendor shipment data.
  - Mechanism: python_callable
  - Inputs: `vendor_a_data`, `vendor_b_data`, `vendor_c_data`
  - Outputs: `cleansed_shipment_data`
  - Parameters: SKU normalization and location enrichment observed conceptually
  - Integration refs: none observed
  - Failure handling: retries=2, retry_delay=PT5M
5. load_to_db — load_to_db
  - Objective: Load the processed shipment data into the inventory database.
  - Mechanism: python_callable
  - Inputs: `cleansed_shipment_data`
  - Outputs: `db_load_complete`
  - Parameters: none observed
  - Integration refs: PostgreSQL inventory database
  - Failure handling: retries=2, retry_delay=PT5M
6. send_summary_email — send_summary_email
  - Objective: Send a summary notification after the database load completes.
  - Mechanism: notification
  - Inputs: `db_load_complete`
  - Outputs: `summary_email_sent`
  - Parameters: recipient and email body unspecified
  - Integration refs: email service
  - Failure handling: retries=2, retry_delay=PT5M

Assumptions / Unknowns:
- The inventory table name is not given explicitly in the structured evidence.
- The enrichment source for location data is not named.
- Timezone, secret references, and notification payload details are unknown.
