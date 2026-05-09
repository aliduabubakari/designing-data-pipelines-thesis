from prefect import flow, task
import requests
import time

@task
def run_ctas_mau_summary():
    """
    Executes a CTAS (Create Table As Select) query in Snowflake to build the
    analytics.mau_summary table from raw source tables.
    This is a placeholder for actual Snowflake execution logic.
    """
    # In a real implementation, this would use a Snowflake connector
    # (e.g., snowflake-connector-python) with a connection from Prefect secrets or blocks.
    # For this example, we simulate success unless an exception is raised.
    sql = (
        "CREATE OR REPLACE TABLE analytics.mau_summary AS "
        "SELECT TO_VARCHAR(A.timestamp, 'YYYY-MM') AS month, "
        "COUNT(DISTINCT B.userid) AS mau "
        "FROM raw_data.session_timestamp A "
        "JOIN raw_data.user_session_channel B ON A.sessionid = B.sessionid "
        "GROUP BY 1;"
    )
    # Simulate query execution
    print(f"Executing SQL: {sql}")
    # Simulate possible failure for demonstration
    # raise Exception("Simulated CTAS failure")
    return "analytics.mau_summary created successfully"

@task
def validate_mau_summary():
    """
    Validates the analytics.mau_summary table after CTAS.
    In a real scenario, this would run validation queries (e.g., row count > 0, no nulls).
    """
    # Simulate validation logic
    print("Validating analytics.mau_summary...")
    # Example: query row count
    # If validation fails, raise an exception to trigger alert
    validation_passed = True  # Set to False to test alert
    if not validation_passed:
        raise ValueError("Validation failed: mau_summary contains invalid data")
    return "Validation passed"

@task
def send_slack_alert(message: str):
    """
    Sends a Slack notification via webhook.
    Requires a SLACK_WEBHOOK_URL to be configured (e.g., via Prefect block or env var).
    """
    # In production, use a secure method to retrieve the webhook URL
    webhook_url = "https://hooks.slack.com/services/your/webhook/url"  # Placeholder
    payload = {"text": message}
    try:
        response = requests.post(webhook_url, json=payload)
        response.raise_for_status()
        print("Slack alert sent successfully")
    except Exception as e:
        print(f"Failed to send Slack alert: {e}")
        # Do not fail the flow on notification failure
        pass

@flow
def run_elt_alert():
    """
    Main flow that:
    1. Runs CTAS to build analytics.mau_summary
    2. Validates the resulting table
    3. Sends a Slack alert if any step fails
    """
    try:
        ctas_result = run_ctas_mau_summary()
        validation_result = validate_mau_summary()
        print("ELT pipeline completed successfully")
    except Exception as e:
        error_message = f"RunELT_Alert failed: {str(e)}"
        print(error_message)
        send_slack_alert(error_message)
        raise  # Re-raise to mark flow as failed

# Scheduling note: To schedule this flow daily, deploy it with:
# prefect deployment build ... --cron "0 0 * * *" --timezone UTC
if __name__ == "__main__":
    run_elt_alert()