# Data Replication to Environments Pipeline

Pipeline Summary:
- Pipeline ID: synthetic-generator-v2__synthetic_fan_out_only_01_data_replication_to_environments.py
- Name: database_replication_fanout
- Purpose: Dump a production database snapshot and replicate it independently to development, staging, and QA environments.
- Execution model: batch
- Topology pattern: fan_out_only
- Business domain: data_replication
- Notes: This case should remain a pure fan-out pattern with no merge step after the three copy branches.

Control Flow:
- Entry points:
  - dump_prod_csv
- Dependencies:
  - dump_prod_csv -> copy_dev
  - dump_prod_csv -> copy_staging
  - dump_prod_csv -> copy_qa

Operational Context:
- Schedule type: cron
- Schedule expression: @daily
- Catchup/backfill: false
- Retries/default retry policy: observed executable tasks use `retries=2` and `retry_delay=PT5M`

External Systems:
- database: Production Database
- database: Development Database (`Dev_DB`)
- database: Staging Database (`Staging_DB`)
- database: QA Database (`QA_DB`)

Data Artifacts / Interfaces:
- file: `/tmp/prod_snapshot_$(date +%Y%m%d).csv` (daily production snapshot)
- database: `Dev_DB` (development target)
- database: `Staging_DB` (staging target)
- database: `QA_DB` (QA target)

Pipeline Steps:
1. dump_prod_csv — dump_prod_csv
  - Objective: Dump the production database into a CSV snapshot.
  - Mechanism: shell_command
  - Inputs: Production Database
  - Outputs: `/tmp/prod_snapshot_$(date +%Y%m%d).csv`
  - Parameters: snapshot naming pattern observed in evidence
  - Integration refs: Production Database
  - Failure handling: retries=2, retry_delay=PT5M
2. copy_dev — copy_dev
  - Objective: Copy the snapshot into the development database.
  - Mechanism: shell_command
  - Inputs: `/tmp/prod_snapshot_$(date +%Y%m%d).csv`
  - Outputs: `Dev_DB`
  - Parameters: target environment=`dev`
  - Integration refs: Development Database
  - Failure handling: retries=2, retry_delay=PT5M
3. copy_staging — copy_staging
  - Objective: Copy the snapshot into the staging database.
  - Mechanism: shell_command
  - Inputs: `/tmp/prod_snapshot_$(date +%Y%m%d).csv`
  - Outputs: `Staging_DB`
  - Parameters: target environment=`staging`
  - Integration refs: Staging Database
  - Failure handling: retries=2, retry_delay=PT5M
4. copy_qa — copy_qa
  - Objective: Copy the snapshot into the QA database.
  - Mechanism: shell_command
  - Inputs: `/tmp/prod_snapshot_$(date +%Y%m%d).csv`
  - Outputs: `QA_DB`
  - Parameters: target environment=`qa`
  - Integration refs: QA Database
  - Failure handling: retries=2, retry_delay=PT5M

Assumptions / Unknowns:
- Start date observed in the structured evidence is `2024-01-01`.
- The concrete copy utility and database engine are unknown.
- Timezone, secret references, environment variables, and resource settings are unknown.
