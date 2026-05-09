from prefect import flow, task
from prefect_snowflake.database import SnowflakeConnector
import requests
import time
from typing import List

@task
def runCTAS_mau_summary():
    connector = SnowflakeConnector.load("snowflake-connector")
    sql = """
        CREATE OR REPLACE TABLE analytics.mau_summary AS
        SELECT TO_VARCHAR(A.timestamp, 'YYYY-MM') AS month, 
               COUNT(DISTINCT B.userid) AS mau 
        FROM raw_data.session_timestamp A 
        JOIN raw_data.user_session_channel B ON A.sessionid = B.sessionid 
        GROUP BY 1;
    """
    connector.execute(sql)

@task
def validate_data():
    connector = SnowflakeConnector.load("snowflake-connector")
    sql = "SELECT COUNT(*) FROM analytics.mau_summary;"
    result = connector.fetch_one(sql)
    if result[0] == 0:
        raise ValueError("Data validation failed: mau_summary table is empty")

@task
def send_slack_alert(success: bool):
    webhook_url = "https://hooks.slack.com/services/your/webhook/url"
    if success:
        message = {"text": "ELT pipeline completed successfully"}
    else:
        message = {"text": "ELT pipeline failed"}
    response = requests.post(webhook_url, json=message)
    response.raise_for_status()

@flow
def RunELT_Alert():
    try:
        runCTAS_mau_summary()
        validate_data()
        send_slack_alert(True)
    except Exception as e:
        send_slack_alert(False)
        raise e

if __name__ == "__main__":
    # Schedule: cron @daily starting 2025-01-10, no catchup
    RunELT_Alert()