# Database Partition Check ETL Pipeline

Pipeline Summary:
- Pipeline ID: synthetic-generator-v2__synthetic_sensor_gated_02_database_partition_check.py
- Name: database_partition_check_etl
- Purpose: Wait for a daily orders-table partition, then extract, transform, and load incremental orders data.
- Execution model: batch
- Topology pattern: sensor_gated
- Business domain: orders_etl
- Notes: This case is useful because the workflow cannot start until a polling precondition succeeds.

Control Flow:
- Entry points:
  - wait_partition
- Dependencies:
  - wait_partition -> extract_incremental
  - extract_incremental -> transform
  - transform -> load

Operational Context:
- Schedule type: cron
- Schedule expression: @daily
- Catchup/backfill: false
- Retries/default retry policy: observed executable tasks use `retries=2` and `retry_delay=PT5M`

External Systems:
- database: `database_conn`

Data Artifacts / Interfaces:
- table: `orders` (partitioned source table)
- signal: `partition_available` (sensor success signal)
- data: `extracted_orders` (incremental extract)
- data: `transformed_orders` (transformed incremental dataset)
- table: `fact_orders` (target warehouse fact table)

Pipeline Steps:
1. wait_partition — wait_partition
  - Objective: Wait until the daily partition becomes available in the `orders` table.
  - Mechanism: wait_poll
  - Inputs: `orders`
  - Outputs: `partition_available`
  - Parameters: SQL partition check observed; `timeout=3600`; `poke_interval=300`
  - Integration refs: `database_conn`
  - Failure handling: retries=2, retry_delay=PT5M
2. extract_incremental — extract_incremental
  - Objective: Extract new orders from the ready partition.
  - Mechanism: python_callable
  - Inputs: `orders`
  - Outputs: `extracted_orders`
  - Parameters: none observed
  - Integration refs: `database_conn`
  - Failure handling: retries=2, retry_delay=PT5M
3. transform — transform
  - Objective: Transform the extracted orders dataset.
  - Mechanism: python_callable
  - Inputs: `extracted_orders`
  - Outputs: `transformed_orders`
  - Parameters: none observed
  - Integration refs: none observed
  - Failure handling: retries=2, retry_delay=PT5M
4. load — load
  - Objective: Load transformed orders into the target fact table.
  - Mechanism: python_callable
  - Inputs: `transformed_orders`
  - Outputs: `fact_orders`
  - Parameters: none observed
  - Integration refs: `database_conn`
  - Failure handling: retries=2, retry_delay=PT5M

Assumptions / Unknowns:
- Start date observed in the structured evidence is `2024-01-01`.
- The underlying database product and warehouse separation are unknown.
- Timezone, secret references, environment variables, and resource settings are unknown.
