from prefect import flow, task
import requests
import logging

# Configure logging
logger = logging.getLogger(__name__)

@task
def run_ctas_mau_summary(schema: str, table: str, sql: str):
    """
    Mechanism: python_callable (simulating Snowflake CTAS via SQL execution)
    Objective: Create or replace analytics table using CTAS with validation.
    """
    # In a real scenario, use snowflake.connector or a Prefect Snowflake block
    # For this implementation, we simulate the execution logic
    logger.info(f"Executing CTAS in schema '{schema}' for table '{table}'")
    logger.info(f"SQL Query: {sql}")
    
    # Simulate successful execution
    success = True 
    if not success:
        raise Exception(f"Failed to execute CTAS for {schema}.{table}")
    
    return f"{schema}.{table}"

@task
def validate_data(table_name: str):
    """
    Objective: Validate the data in the newly created table.
    """
    logger.info(f"Validating data in {table_name}...")
    # Simulate validation logic (e.g., checking if row count > 0)
    validation_passed = True
    if not validation_passed:
        raise ValueError(f"Data validation failed for {table_name}")
    return True

@task
def send_slack_notification(message: str, webhook_url: str):
    """
    Mechanism: http_request
    Objective: Send Slack alerts on failures.
    """
    logger.info(f"Sending Slack notification: {message}")
    # In a real scenario, this would be a POST request to the Slack Webhook
    # payload = {"text": message}
    # response = requests.post(webhook_url, json=payload)
    # response.raise_for_status()
    return True

@flow(name="RunELT_Alert")
def run_elt_alert_flow(slack_webhook_url: str = "https://hooks.slack.com/services/mock/url"):
    """
    Pipeline Summary:
    Builds ELT tables using SQL CTAS with Snowflake, validates data, 
    and sends Slack alerts on failures.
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
        created_table = run_ctas_mau_summary(
            schema=target_schema,
            table=target_table,
            sql=ctas_sql
        )

        # Step 2: Validate Data
        validate_data(table_name=created_table)
        
        logger.info("ELT process completed successfully.")

    except Exception as e:
        error_msg = f"Pipeline keeyong__airflow-bootcamp__run_elt_error failed: {str(e)}"
        logger.error(error_msg)
        
        # Step 3: Notification on failure
        send_slack_notification(
            message=error_msg,
            webhook_url=slack_webhook_url
        )
        # Re-raise to ensure the flow run is marked as Failed in Prefect
        raise e

if __name__ == "__main__":
    # Deployment Scheduling Note:
    # To schedule this as a cron job (@daily), use:
    # prefect deployment build ./this_file.py:run_elt_alert_flow -n "daily-elt" --cron "@daily"
    run_elt_alert_flow()