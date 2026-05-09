# Mahidol AQI Alert Pipeline

Pipeline Summary:
- Pipeline ID: 6587093polakornming__RiskAlertPM25__mahidol_aqi_report_pipeline_alert.py
- Name: mahidol_aqi_pipeline_v2_alert_1
- Purpose: Send AQI-based email alerts using previously prepared Mahidol AQI data and local notification configuration.
- Execution model: batch
- Topology pattern: linear
- Business domain: environmental_monitoring
- Notes: The evidence explicitly says earlier ETL tasks are commented out and only the alerting task is active in the current pipeline state.

Control Flow:
- Entry points:
  - alert_email
- Dependencies:
  - none observed beyond the single active task

Operational Context:
- Schedule type: manual
- Start date: 2025-03-20
- Catchup/backfill: false

External Systems:
- http_api: Mahidol AQI report website
- database: PostgreSQL (`postgres_conn`) for the broader pipeline context, not necessarily active in the current step
- email: Gmail SMTP (`smtp.gmail.com:587`)
- filesystem: local AQI-data and config files

Data Artifacts / Interfaces:
- file: `/opt/airflow/data/tmp_mahidol.json`
- file: `/opt/airflow/config/pm25_alert_emails.txt`
- file: `/opt/airflow/config/config.conf`
- notification: `email_alert`

Pipeline Steps:
1. alert_email — alert_email
  - Objective: Send email alerts based on AQI values in the prepared Mahidol dataset.
  - Mechanism: python_callable
  - Inputs: `/opt/airflow/data/tmp_mahidol.json`, `/opt/airflow/config/pm25_alert_emails.txt`, `/opt/airflow/config/config.conf`
  - Outputs: `email_alert`
  - Parameters: `LATITUDE=13.794606`, `LONGITUDE=100.327256`, `DESCRIPTION=คณะสิ่งแวดล้อมและทรัพยากรศาสตร์ มหาวิทยาลัยมหิดล`, `COUNTRY=Thailand`, `STATE=Nakhon Pathom`, `CITY=Salaya`
  - Integration refs: email service, filesystem
  - Failure handling: unknown

Assumptions / Unknowns:
- The current active workflow should be modeled as a one-step alert pipeline rather than reconstructing the commented-out ETL stages.
- Email credentials and alert thresholds are not specified in the structured evidence.
