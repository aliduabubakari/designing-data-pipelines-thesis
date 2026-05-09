from prefect import flow, task
from prefect.triggers import failed_only
from prefect_snowflake import SnowflakeConnector
import os
import requests

"""
Pipeline: keeyong__airflow-bootcamp__run_elt_error.py
Name: RunELT_Alert
Purpose: Builds ELT tables using SQL CTAS with Snowflake, validates data, and sends Slack alerts on failures
Execution model: batch
Topology pattern: linear

Scheduling:
- Schedule type: cron
- Schedule expression: @daily
- Start date: 2025-01-10
- Catchup/backfill: False
"""

@task
def runCTAS_mau_summary(snowflake_conn_block: str, schema: str, table: str, select_sql: str):
    """
    Execute a CTAS (Create Table As Select) operation in Snowflake.
    """
    connector = SnowflakeConnector.load(snowflake_conn_block)
    full_sql = f"CREATE OR REPLACE TABLE {schema}.{table} AS {select_sql}"
    with connector.get_connection() as conn:
        with conn.cursor() as cur:
            cur.execute(full_sql)
            conn.commit()

@task
def send_slack_alert(webhook_url: str, message: str):
    """
    Send a notification message to a Slack channel via incoming webhook.
    """
    response = requests.post(webhook_url, json={"text": message})
    response.raise_for_status()

@flow
def run_elt_alert(
    snowflake_conn_block: str = "snowflake_conn",
    schema: str = "analytics",
    table: str = "mau_summary",
    select_sql: str = "SELECT TO_VARCHAR(A.timestamp, 'YYYY-MM') AS month, COUNT(DISTINCT B.userid) AS mau FROM raw_data.session_timestamp A JOIN raw_data.user_session_channel B ON A.sessionid = B.sessionid GROUP BY 1"
):
    """
    Main flow: runs CTAS to build MAU summary table and sends Slack alert on failure.
    """
    slack_webhook_url = os.getenv("SLACK_WEBHOOK_URL")
    if not slack_webhook_url:
        raise ValueError("SLACK_WEBHOOK_URL environment variable not set")
    
    ctas_task = runCTAS_mau_summary(snowflake_conn_block, schema, table, select_sql)
    alert_task = send_slack_alert(
        slack_webhook_url,
        f"ELT job failed for table {schema}.{table}",
        upstream_tasks=[ctas_task],
        trigger=failed_only
    )

if __name__ == '__main__':
    run_elt_alert()