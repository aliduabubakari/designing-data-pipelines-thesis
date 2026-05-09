from prefect import flow, task
import requests
import logging

# Mocking a Snowflake connection for executable demonstration
# In production, use snowflake-connector-python or a Prefect Snowflake block
class SnowflakeConnection:
    def execute(self, sql: str):
        logging.info(f"Executing SQL on Snowflake: {sql}")
        # Simulate successful execution
        return True

snowflake_conn = SnowflakeConnection()

@task
def run_ctas_mau_summary(schema: str, table: str, sql: str):
    """
    Creates or replaces the analytics table using CTAS.
    """
    target_table = f"{schema}.{table}"
    logging.info(f"Starting CTAS for {target_table}")
    
    try:
        # Mechanism: sql_query
        success = snowflake_conn.execute(sql)
        if not success:
            raise Exception("SQL Execution failed")
        logging.info(f"Successfully created {target_table}")
        return target_table
    except Exception as e:
        logging.error(f"Error during CTAS for {target_table}: {str(e)}")
        raise e

@task
def send_slack_alert(error_message: str):
    """
    Sends a notification to Slack upon failure.
    """
    # Mechanism: http_request
    webhook_url = "https://hooks.slack.com/services/T000/B000/XXXX" # Default placeholder
    payload = {"text": f"🚨 *ELT Pipeline Failure*: {error_message}"}
    
    try:
        # In a real scenario, we would use requests.post(webhook_url, json=payload)
        logging.info(f"Notification sent to Slack: {payload['text']}")
    except Exception as e:
        logging.error(f"Failed to send Slack notification: {str(e)}")

@flow(name="RunELT_Alert")
def run_elt_alert_flow():
    """
    Orchestrates the ELT process for MAU summary with error handling.
    """
    # Step Parameters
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
        # Step 1: runCTAS_mau_summary
        run_ctas_mau_summary(
            schema=params["schema"], 
            table=params["table"], 
            sql=params["sql"]
        )
    except Exception as e:
        # Mechanism: notification
        send_slack_alert(f"runCTAS_mau_summary failed: {str(e)}")
        raise e

if __name__ == "__main__":
    # Deployment Scheduling Note:
    # To schedule this @daily starting 2025-01-10, use:
    # prefect deployment build run_elt_alert_flow.py:run_elt_alert_flow \
    #   --cron "0 0 * * *" --start-date 2025-01-10T00:00:00
    run_elt_alert_flow()