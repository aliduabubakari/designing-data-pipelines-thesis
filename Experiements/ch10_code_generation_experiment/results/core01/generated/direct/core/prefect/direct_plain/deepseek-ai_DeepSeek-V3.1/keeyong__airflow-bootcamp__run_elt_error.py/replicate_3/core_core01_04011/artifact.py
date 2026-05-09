from prefect import flow, task
from prefect_snowflake.database import SnowflakeConnector
import requests
import time
from typing import Optional

@task
def runCTAS_mau_summary(snowflake_conn: SnowflakeConnector) -> None:
    sql_query = """
    CREATE OR REPLACE TABLE analytics.mau_summary AS
    SELECT TO_VARCHAR(A.timestamp, 'YYYY-MM') AS month, 
           COUNT(DISTINCT B.userid) AS mau 
    FROM raw_data.session_timestamp A 
    JOIN raw_data.user_session_channel B ON A.sessionid = B.sessionid 
    GROUP BY 1;
    """
    snowflake_conn.execute(sql_query)

@task
def validate_data(snowflake_conn: SnowflakeConnector) -> bool:
    validation_query = """
    SELECT COUNT(*) 
    FROM analytics.mau_summary 
    WHERE mau IS NULL OR month IS NULL;
    """
    result = snowflake_conn.fetch_one(validation_query)
    return result[0] == 0

@task
def send_slack_alert(success: bool, message: Optional[str] = None) -> None:
    webhook_url = "YOUR_SLACK_WEBHOOK_URL"
    if success:
        payload = {"text": "ELT pipeline completed successfully!"}
    else:
        payload = {"text": f"ELT pipeline failed: {message}"}
    requests.post(webhook_url, json=payload)

@flow
def runELT_Alert():
    snowflake_conn = SnowflakeConnector.load("snowflake-connector")
    try:
        runCTAS_mau_summary(snowflake_conn)
        is_valid = validate_data(snowflake_conn)
        if not is_valid:
            raise Exception("Data validation failed: null values found.")
        send_slack_alert(True)
    except Exception as e:
        send_slack_alert(False, str(e))
        raise

if __name__ == "__main__":
    # Deployment scheduling: cron @daily starting 2025-01-10, catchup=False
    runELT_Alert()