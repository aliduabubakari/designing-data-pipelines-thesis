import subprocess
import requests
from prefect import flow, task, get_run_logger

@task
def run_ctas_mau_summary(schema: str, table: str, sql: str):
    """
    Executes a CTAS (Create Table As Select) operation in Snowflake.
    Mechanism: sql_query
    """
    logger = get_run_logger()
    logger.info(f"Executing CTAS for {schema}.{table}...")
    
    # In a real scenario, use snowflake-connector-python or a Prefect Snowflake block
    # For this executable module, we simulate the SQL execution logic
    try:
        # Simulated SQL execution
        logger.info(f"Running SQL: {sql}")
        # Example: conn = snowflake.connector.connect(...)
        # conn.cursor().execute(f"CREATE OR REPLACE TABLE {schema}.{table} AS {sql}")
        logger.info(f"Successfully created table {schema}.{table}")
        return True
    except Exception as e:
        logger.error(f"SQL Execution failed: {str(e)}")
        raise e

@task
def send_slack_notification(message: str):
    """
    Sends a notification to Slack on failure.
    Mechanism: notification / http_request
    """
    logger = get_run_logger()
    logger.info("Sending failure notification to Slack...")
    
    # Simulated Slack Webhook call
    webhook_url = "https://hooks.slack.com/services/T000/B000/XXXX"
    payload = {"text": message}
    
    try:
        # requests.post(webhook_url, json=payload, timeout=10)
        logger.info(f"Slack notification sent: {message}")
    except Exception as e:
        logger.error(f"Failed to send Slack notification: {str(e)}")

@flow(name="RunELT_Alert")
def run_elt_alert_flow():
    """
    Orchestrates the ELT process for MAU summary with error handling.
    Topology: Linear
    """
    logger = get_run_logger()
    
    # Parameters
    params = {
        "schema": "analytics",
        "table": "mau_summary",
        "sql": (
            "SELECT TO_VARCHAR(A.timestamp, 'YYYY-MM') AS month, "
            "COUNT(DISTINCT B.userid) AS mau "
            "FROM raw_data.session_timestamp A "
            "JOIN raw_data.user_session_channel B ON A.sessionid = B.sessionid "
            "GROUP BY 1;"
        )
    }

    try:
        # Step 1: Run CTAS
        run_ctas_mau_summary(
            schema=params["schema"], 
            table=params["table"], 
            sql=params["sql"]
        )
    except Exception as e:
        # Failure Path: Send Slack Alert
        error_msg = f"Pipeline RunELT_Alert failed at runCTAS_mau_summary. Error: {str(e)}"
        send_slack_notification(message=error_msg)
        raise e

if __name__ == "__main__":
    # Deployment Scheduling Note:
    # To schedule this @daily starting 2025-01-10, use a Prefect Deployment:
    # prefect deployment build run_elt_alert_flow.py:run_elt_alert_flow -n daily-elt --cron "0 0 * * *"
    run_elt_alert_flow()