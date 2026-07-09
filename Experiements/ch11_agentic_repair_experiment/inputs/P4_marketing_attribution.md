# Marketing Attribution ETL Pipeline

Pipeline Summary:
- Pipeline ID: marketing_attribution_etl
- Name: marketing_attribution_dag
- Target: The pipeline processes marketing campaign data, customer touchpoints, and conversion events to compute multi-touch attribution weights and generate daily attribution reports.

Data Sources:
1. Campaign data from PostgreSQL (table: marketing.campaigns) containing campaign_id, name, channel, start_date, end_date, budget
2. Customer touchpoint logs from S3 (JSONL files, path: s3://marketing-data/touchpoints/{date}/) containing customer_id, campaign_id, touchpoint_type, timestamp, channel, metadata
3. Conversion events from PostgreSQL (table: marketing.conversions) containing conversion_id, customer_id, campaign_id, conversion_value, converted_at
4. Customer master data from PostgreSQL (table: customers) containing customer_id, segment, acquisition_channel, signup_date

Pipeline Tasks:
1. Extract campaign data from PostgreSQL (read-only query filtering active campaigns by date range)
2. Download touchpoint JSONL files from S3 for the current date partition
3. Extract conversion events from PostgreSQL for matching date range
4. Join touchpoints with campaign metadata to enrich with channel and budget info
5. Join enriched touchpoints with customer master data to add segment information
6. Match touchpoints to conversions using customer_id and time window logic (touchpoint must precede conversion by ≤ 30 days)
7. Compute multi-touch attribution weights using a linear model: first-touch 40%, last-touch 40%, intermediate 20% distributed evenly
8. Aggregate attribution weights by campaign and channel to produce daily summary
9. Validate attribution totals (must sum to 100% ± 1% tolerance; raise alert if violated)
10. Load attribution results into PostgreSQL table marketing.attribution_daily
11. Generate a daily attribution report (CSV) and upload to S3 (path: s3://marketing-data/reports/attribution/{date}/)
12. Send Slack notification on completion with summary statistics (total conversions, top 3 campaigns by attributed value)

Dependencies:
- Tasks 1, 2, 3 run in parallel at the start
- Task 4 depends on tasks 1 and 2
- Task 5 depends on task 4
- Task 6 depends on tasks 3 and 5
- Task 7 depends on task 6
- Task 8 depends on task 7
- Task 9 depends on task 8
- Task 10 depends on task 9
- Task 11 depends on task 10
- Task 12 depends on tasks 10 and 11

Schedule: Daily at 02:00 UTC
Retry policy: 3 retries with exponential backoff starting at 5 minutes
Timeouts: Extract tasks 10 min, transform tasks 15 min, load tasks 10 min
