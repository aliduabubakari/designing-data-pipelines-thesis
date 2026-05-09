# Backup Strategy Selector

Pipeline Summary:
- Pipeline ID: synthetic-generator-v2__synthetic_branch_merge_02_backup_strategy_selector.py
- Name: backup_strategy_selector
- Purpose: Determine whether to run a full or incremental database backup, verify the resulting backup, and finalize the maintenance workflow.
- Execution model: batch
- Topology pattern: branch_merge
- Business domain: database_maintenance
- Notes: The branch decision depends on day-of-week logic, with a full backup on Saturday and incremental backups on weekdays.

Control Flow:
- Entry points:
  - start_backup_process
- Dependencies:
  - start_backup_process -> date_check_task
  - date_check_task -> full_backup_task
  - date_check_task -> incremental_backup_task
  - full_backup_task -> verify_backup_task
  - incremental_backup_task -> verify_backup_task
  - verify_backup_task -> backup_complete

Operational Context:
- Schedule type: cron
- Schedule expression: @daily
- Start date: 2024-01-01
- Catchup/backfill: false
- Retries/default retry policy: observed executable tasks use `retries=2` and `retry_delay=5 minutes`

External Systems:
- database: protected database target

Data Artifacts / Interfaces:
- control: `backup_strategy_branch`
- file: `backup_file`
- data: `verification_result`

Pipeline Steps:
1. start_backup_process — start_backup_process
  - Objective: Initialize the backup workflow.
  - Mechanism: unknown
  - Inputs: none observed
  - Outputs: control token to start strategy selection
  - Parameters: none observed
  - Integration refs: none observed
  - Failure handling: unknown
2. date_check_task — date_check_task
  - Objective: Determine the day of week and choose the backup strategy.
  - Mechanism: python_callable
  - Inputs: execution date
  - Outputs: `backup_strategy_branch`
  - Parameters: Saturday -> full backup, weekday -> incremental backup
  - Integration refs: none observed
  - Failure handling: retries=2, retry_delay=5 minutes
3. full_backup_task — full_backup_task
  - Objective: Perform a full database backup.
  - Mechanism: shell_command
  - Inputs: branch signal from `date_check_task`
  - Outputs: `backup_file`
  - Parameters: none observed
  - Integration refs: database
  - Failure handling: retries=2, retry_delay=5 minutes
4. incremental_backup_task — incremental_backup_task
  - Objective: Perform an incremental database backup.
  - Mechanism: shell_command
  - Inputs: branch signal from `date_check_task`
  - Outputs: `backup_file`
  - Parameters: none observed
  - Integration refs: database
  - Failure handling: retries=2, retry_delay=5 minutes
5. verify_backup_task — verify_backup_task
  - Objective: Verify backup integrity and completeness.
  - Mechanism: shell_command
  - Inputs: `backup_file`
  - Outputs: `verification_result`
  - Parameters: none observed
  - Integration refs: filesystem or backup storage, unspecified
  - Failure handling: retries=2, retry_delay=5 minutes
6. backup_complete — backup_complete
  - Objective: Finalize the backup workflow.
  - Mechanism: unknown
  - Inputs: `verification_result`
  - Outputs: completion token
  - Parameters: none observed
  - Integration refs: none observed
  - Failure handling: unknown

Assumptions / Unknowns:
- Placeholder start/end tasks should be treated as orchestration markers, not business operations.
- Concrete backup storage location is not specified.
