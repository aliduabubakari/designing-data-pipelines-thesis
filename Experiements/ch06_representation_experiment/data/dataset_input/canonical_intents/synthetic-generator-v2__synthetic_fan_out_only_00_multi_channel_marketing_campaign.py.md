# Multi-Channel Marketing Campaign

Pipeline Summary:
- Pipeline ID: synthetic-generator-v2__synthetic_fan_out_only_00_multi_channel_marketing_campaign.py
- Name: multi_channel_marketing_campaign
- Purpose: Load customer-segment data and trigger parallel email, SMS, and push-notification campaigns.
- Execution model: batch
- Topology pattern: fan_out_only
- Business domain: marketing
- Notes: This case is a pure fan-out pattern with no reconvergence step in the described evidence.

Control Flow:
- Entry points:
  - load_customer_segment_csv
- Dependencies:
  - load_customer_segment_csv -> send_email_campaign
  - load_customer_segment_csv -> send_sms_campaign
  - load_customer_segment_csv -> send_push_notification

Operational Context:
- Schedule type: cron
- Schedule expression: @daily
- Start date: 2024-01-01
- Catchup/backfill: false
- Retries/default retry policy: observed executable tasks use `retries=2` and `retry_delay=PT5M`

External Systems:
- filesystem: customer-segment CSV file source
- email: email campaign delivery service
- http_api: SMS delivery service
- http_api: push-notification delivery service

Data Artifacts / Interfaces:
- file: `customer_segment_csv` (customer segment CSV with contact fields)
- data: `customer_segments` (loaded customer-segment dataset)
- notification: `email_campaign_results` (email campaign results)
- notification: `sms_campaign_results` (SMS campaign results)
- notification: `push_notification_campaign_results` (push campaign results)

Pipeline Steps:
1. load_customer_segment_csv — load_customer_segment_csv
  - Objective: Load customer segment data from CSV.
  - Mechanism: python_callable
  - Inputs: `customer_segment_csv`
  - Outputs: `customer_segments`
  - Parameters: none observed
  - Integration refs: filesystem
  - Failure handling: retries=2, retry_delay=PT5M
2. send_email_campaign — send_email_campaign
  - Objective: Send the email campaign to the selected segment.
  - Mechanism: python_callable
  - Inputs: `customer_segments`
  - Outputs: `email_campaign_results`
  - Parameters: none observed
  - Integration refs: email service
  - Failure handling: retries=2, retry_delay=PT5M
3. send_sms_campaign — send_sms_campaign
  - Objective: Send the SMS campaign to the selected segment.
  - Mechanism: python_callable
  - Inputs: `customer_segments`
  - Outputs: `sms_campaign_results`
  - Parameters: none observed
  - Integration refs: SMS API
  - Failure handling: retries=2, retry_delay=PT5M
4. send_push_notification — send_push_notification
  - Objective: Send the push-notification campaign to the selected segment.
  - Mechanism: python_callable
  - Inputs: `customer_segments`
  - Outputs: `push_notification_campaign_results`
  - Parameters: none observed
  - Integration refs: push-notification API
  - Failure handling: retries=2, retry_delay=PT5M

Assumptions / Unknowns:
- Campaign creative content and channel-specific payload schemas are not specified.
- The HTTP API services are described generically rather than with concrete provider identifiers.
- Timezone, credentials, and channel-level rate limits are unknown.
