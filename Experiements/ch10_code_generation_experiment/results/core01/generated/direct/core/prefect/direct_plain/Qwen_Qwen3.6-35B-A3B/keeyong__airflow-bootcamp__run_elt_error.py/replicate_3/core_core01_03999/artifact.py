import os
import requests
import snowflake.connector
from prefect import flow, task

@task
def run_ctas_mau_summary():
    """
    Creates or replaces the analytics.mau_summary table using a CTAS query.
    Reads from raw_data.session_timestamp and raw_data.user_session_channel.
    """
    conn = snowflake.connector.connect(
        account=os.getenv("SNOWFLAKE_ACCOUNT"),
        user=os.getenv("SNOWFLAKE_USER"),
        password=os.getenv("SNOWFLAKE_PASSWORD"),
        warehouse=os.getenv("SNOWFLAKE_WAREHOUSE"),
        database=os.getenv("SNOWFLAKE_DATABASE"),
        schema="raw_data"
    )
    cursor = conn.cursor()
    sql = """
    CREATE OR REPLACE TABLE analytics.mau_summary AS
    SELECT TO_VARCHAR(A.timestamp, 'YYYY-MM') AS month, COUNT(DISTINCT B.userid) AS mau
    FROM raw_data.session_timestamp A
    JOIN raw_data.user_session_channel B ON A.sessionid = B.sessionid
    GROUP BY 1;
    """
    cursor.execute(sql)
    conn.commit()
    cursor.close()
    conn.close()
    return True

@task
def validate_mau_summary():
    """Validates that the mau_summary table was populated correctly."""
    conn = snowflake.connector.connect(
        account=os.getenv("SNOWFLAKE_ACCOUNT"),
        user=os.getenv("SNOWFLAKE_USER"),
        password=os.getenv("SNOWFLAKE_PASSWORD"),
        warehouse=os.getenv("SNOWFLAKE_WAREHOUSE"),
        database=os.getenv("SNOWFLAKE_DATABASE"),
        schema="analytics"
    )
    cursor = conn.cursor()
    cursor.execute("SELECT COUNT(*) FROM analytics.mau_summary")
    row_count = cursor.fetchone()[0]
    cursor.close()
    conn.close()

    if row_count == 0:
        raise ValueError("Data validation failed: analytics.mau_summary is empty.")
    return True

@task
def send_slack_alert(message: str):
    """Sends a failure notification to Slack via webhook."""
    webhook_url = os.getenv("SLACK_WEBHOOK_URL")
    if not webhook_url:
        print(f"[Prefect] Slack alert skipped (no SLACK_WEBHOOK_URL configured): {message}")
        return
    requests.post(webhook_url, json={"text": message})

@flow
def run_elt_alert():
    """
    Pipeline: RunELT_Alert
    Purpose: Builds ELT tables using SQL CTAS with Snowflake, validates data, and sends Slack alerts on failures.
    Schedule: @daily cron starting 2025-01-10 with catchup=False.
    Deployment scheduling note: Configure this flow in a Prefect deployment with a cron schedule expression
    '@daily' and set the start date to '2025-01-10' to match the original Airflow DAG configuration.
    """
    try:
        run_ctas_mau_summary()
        validate_mau_summary()
    except Exception as e:
        send_slack_alert(f"ELT Alert failed: {e}")
        raise

if __name__ == "__main__":
    run_elt_alert()