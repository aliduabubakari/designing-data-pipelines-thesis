# Fraud Detection Triage Pipeline

Pipeline Summary:
- Pipeline ID: synthetic-generator-v2__synthetic_branch_merge_01_fraud_detection_triage.py
- Name: fraud_detection_triage
- Purpose: Process a daily transaction batch, compute risk scores, route transactions by risk decision, and converge both routes into a final notification step.
- Execution model: batch
- Topology pattern: branch_merge
- Business domain: fraud_detection
- Notes: This case is structurally important because the routing branch must preserve two alternative downstream paths that later rejoin.

Control Flow:
- Entry points:
  - analyze_transactions
- Dependencies:
  - analyze_transactions -> route_transaction
  - route_transaction -> route_to_manual_review
  - route_transaction -> route_to_auto_approve
  - route_to_manual_review -> send_notification
  - route_to_auto_approve -> send_notification

Operational Context:
- Schedule type: cron
- Schedule expression: @daily
- Catchup/backfill: false
- Retries/default retry policy: observed executable tasks use `retries=2` and `retry_delay=PT5M`

External Systems:
- filesystem: transaction batch source file

Data Artifacts / Interfaces:
- file: `transaction_batch.csv` (daily transaction input batch; original evidence names this as transaction CSV file)
- data: `risk_score` (computed risk signal per transaction batch)
- control: `routing_decision` (decision output controlling branch choice)
- data: `manual_review_status` (result of manual-review route)
- data: `auto_approval_status` (result of auto-approval route)
- notification: `processing_complete_notification` (completion notification after both routes)

Pipeline Steps:
1. analyze_transactions — analyze_transactions
  - Objective: Analyze the transaction batch and calculate a risk score.
  - Mechanism: python_callable
  - Inputs: `transaction_batch.csv`
  - Outputs: `risk_score`
  - Parameters: none observed
  - Integration refs: none observed
  - Failure handling: retries=2, retry_delay=PT5M
2. route_transaction — route_transaction
  - Objective: Apply routing logic based on the computed risk score.
  - Mechanism: python_callable
  - Inputs: `risk_score`
  - Outputs: `routing_decision`
  - Parameters: risk-threshold logic unknown
  - Integration refs: none observed
  - Failure handling: retries=2, retry_delay=PT5M
3. route_to_manual_review — route_to_manual_review
  - Objective: Send high-risk transactions through the manual-review path.
  - Mechanism: python_callable
  - Inputs: `routing_decision`
  - Outputs: `manual_review_status`
  - Parameters: none observed
  - Integration refs: none observed
  - Failure handling: retries=2, retry_delay=PT5M
4. route_to_auto_approve — route_to_auto_approve
  - Objective: Auto-approve low-risk transactions.
  - Mechanism: python_callable
  - Inputs: `routing_decision`
  - Outputs: `auto_approval_status`
  - Parameters: none observed
  - Integration refs: none observed
  - Failure handling: retries=2, retry_delay=PT5M
5. send_notification — send_notification
  - Objective: Send a final processing notification after branch completion.
  - Mechanism: python_callable
  - Inputs: `manual_review_status`, `auto_approval_status`
  - Outputs: `processing_complete_notification`
  - Parameters: none observed
  - Integration refs: none observed
  - Failure handling: retries=2, retry_delay=PT5M

Assumptions / Unknowns:
- Start date observed in the structured evidence is `2024-01-01`.
- The routing threshold and notification channel are unknown.
- Timezone, secret references, environment variables, and resource settings are unknown.
