# Content Moderation Pipeline

Pipeline Summary:
- Pipeline ID: synthetic-generator-v2__synthetic_branch_merge_05_content_moderation_pipeline.py
- Name: content_moderation_pipeline
- Purpose: Scan user-generated content, apply a toxicity-based routing decision, either remove and flag or publish content, and record an audit log.
- Execution model: batch
- Topology pattern: branch_merge
- Business domain: content_moderation
- Notes: The moderation note mentions a toxicity threshold of `0.7`, but the exact executable rule is not specified.

Control Flow:
- Entry points:
  - scan_csv
- Dependencies:
  - scan_csv -> toxicity_check
  - toxicity_check -> remove_and_flag_content
  - toxicity_check -> publish_content
  - remove_and_flag_content -> audit_log
  - publish_content -> audit_log

Operational Context:
- Schedule type: cron
- Schedule expression: @daily
- Start date: 2024-01-01
- Catchup/backfill: false
- Retries/default retry policy: observed executable tasks use `retries=2` and `retry_delay=PT5M`

Data Artifacts / Interfaces:
- file: `/data/user_content.csv`
- data: `scan_results`
- control: `routing_decision`
- data: `removal_action_results`
- data: `publication_results`
- data: `audit_log_entry`

Pipeline Steps:
1. scan_csv — scan_csv
  - Objective: Scan the CSV file of user-generated content.
  - Mechanism: python_callable
  - Inputs: `/data/user_content.csv`
  - Outputs: `scan_results`
  - Parameters: none observed
  - Integration refs: filesystem
  - Failure handling: retries=2, retry_delay=PT5M
2. toxicity_check — toxicity_check
  - Objective: Evaluate toxicity and choose the downstream moderation path.
  - Mechanism: python_callable
  - Inputs: `scan_results`
  - Outputs: `routing_decision`
  - Parameters: toxicity threshold observed conceptually as `0.7`
  - Integration refs: none observed
  - Failure handling: retries=2, retry_delay=PT5M
3. remove_and_flag_content — remove_and_flag_content
  - Objective: Remove toxic content and flag the associated account for review.
  - Mechanism: python_callable
  - Inputs: `scan_results`
  - Outputs: `removal_action_results`
  - Parameters: none observed
  - Integration refs: none observed
  - Failure handling: retries=2, retry_delay=PT5M
4. publish_content — publish_content
  - Objective: Publish safe content to the platform.
  - Mechanism: python_callable
  - Inputs: `scan_results`
  - Outputs: `publication_results`
  - Parameters: none observed
  - Integration refs: none observed
  - Failure handling: retries=2, retry_delay=PT5M
5. audit_log — audit_log
  - Objective: Write an audit-log entry for the moderation action.
  - Mechanism: python_callable
  - Inputs: `removal_action_results`, `publication_results`
  - Outputs: `audit_log_entry`
  - Parameters: none observed
  - Integration refs: none observed
  - Failure handling: retries=2, retry_delay=PT5M

Assumptions / Unknowns:
- The moderation model, the audit sink, and the publication target are not named explicitly.
