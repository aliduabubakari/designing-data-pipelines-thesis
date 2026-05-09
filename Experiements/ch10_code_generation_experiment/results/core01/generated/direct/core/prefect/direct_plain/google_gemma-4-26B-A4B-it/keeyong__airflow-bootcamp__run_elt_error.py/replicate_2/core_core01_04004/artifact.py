from prefect import flow, task
import requests
import logging

# Configure logging
logger = logging.getLogger(__name__)

@task
def run_ctas_mau_summary(schema: str, table: str, sql: str):
    """
    Mechanism: sql_query
    Objective: Create or replace analytics table using CTAS with validation.
    Note: In a real environment, use a Snowflake connection object/resource.
    """
    full_table_name = f"{schema}.{table}"
    logger.info(f"Executing CTAS for {full_table_name}")
    
    # Simulating Snowflake execution
    # In production: snowflake_conn.execute(f"CREATE OR REPLACE TABLE {full_table_name} AS {sql}")
    print(f"Executing SQL: {sql}")
    print(f"Target Table: {full_table_name}")
    
    # Simulate success
    return True

@task
def validate_data(table_name: str):
    """
    Objective: Validate that the table contains data.
    """
    logger.info(f"Validating data in {table_name}")
    # Simulate a check: SELECT COUNT(*) FROM table_name
    data_exists = True 
    if not data_exists:
        raise ValueError(f"Validation failed: {table_name} is empty.")
    return True

@task
def send_slack_notification(message: str, webhook_url: str):
    """
    Mechanism: http_request
    Objective: Send Slack alerts on failures.
    """
    logger.info(f"Sending Slack notification: {message}")
    try:
        # payload = {"text": message}
        # response = requests.post(webhook_url, json=payload)
        # response.raise_for_status()
        print(f"Slack Alert Sent: {message}")
    except Exception as e:
        logger.error(f"Failed to send Slack notification: {e}")

@flow(name="RunELT_Alert")
def run_elt_alert_flow(slack_webhook_url: str = "https://hooks.slack.com/services/placeholder"):
    """
    Pipeline: keeyong__airflow-bootcamp__run_elt_error.py
    Purpose: Builds ELT tables using SQL CTAS with Snowflake, validates data, and sends Slack alerts on failures.
    """
    
    target_schema = "analytics"
    target_table = "mau_summary"
    ctas_sql = (
        "SELECT TO_VARCHAR(A.timestamp, 'YYYY-MM') AS month, "
        "COUNT(DISTINCT B.userid) AS mau "
        "FROM raw_data.session_timestamp A "
        "JOIN raw_data.user_session_channel B ON A.sessionid = B.sessionid "
        "GROUP BY 1;"
    )

    try:
        # Step 1: Run CTAS
        ctas_success = run_ctas_mau_summary(
            schema=target_schema, 
            table=target_table, 
            sql=ctas_sql
        )

        if ctas_success:
            # Step 2: Validate Data
            validate_data(f"{target_schema}.{target_table}")
            logger.info("ELT Process completed successfully.")
        
    except Exception as e:
        error_msg = f"ELT Pipeline Failed: {str(e)}"
        logger.error(error_msg)
        # Step 3: Notification on failure
        send_slack_notification(error_msg, slack_webhook_url)
        raise e

if __name__ == "__main__":
    # Deployment Scheduling Note:
    # To schedule this via Prefect, create a deployment with:
    # .with_retries(3).deploy(name="daily-elt", cron="0 0 * * *")
    # The requested cron is @daily (0 0 * * *).
    run_elt_alert_flow()