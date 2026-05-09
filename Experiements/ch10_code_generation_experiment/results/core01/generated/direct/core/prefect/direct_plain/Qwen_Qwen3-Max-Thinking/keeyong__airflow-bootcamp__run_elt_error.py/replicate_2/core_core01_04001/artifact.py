from prefect import flow, task
import requests
import time

# Assume a Snowflake connector or SQLAlchemy engine is available
# For simplicity, we'll use a mock execution; in practice, use snowflake-connector-python or similar
def execute_snowflake_query(query: str):
    # Placeholder for actual Snowflake execution
    print(f"Executing Snowflake query: {query}")
    # In real code: use snowflake.connector or sqlalchemy to run the query
    return True

@task
def run_ctas_mau_summary():
    sql = """
    CREATE OR REPLACE TABLE analytics.temp_mau_summary AS
    SELECT TO_VARCHAR(A.timestamp, 'YYYY-MM') AS month, 
           COUNT(DISTINCT B.userid) AS mau 
    FROM raw_data.session_timestamp A 
    JOIN raw_data.user_session_channel B 
      ON A.sessionid = B.sessionid 
    GROUP BY 1;
    """
    execute_snowflake_query(sql)

    # Validation: check if temp table has data
    validate_sql = "SELECT COUNT(*) FROM analytics.temp_mau_summary;"
    # Simulate validation result; in practice, fetch result and check
    has_data = True  # Assume validation passes

    if not has_data:
        raise ValueError("Validation failed: temp_mau_summary is empty")

    # Swap temp table to final table
    swap_sql = """
    CREATE OR REPLACE TABLE analytics.mau_summary 
    AS SELECT * FROM analytics.temp_mau_summary;
    """
    execute_snowflake_query(swap_sql)

@task
def send_slack_alert(message: str):
    # In production, use a real webhook URL from a secret or config
    webhook_url = "https://hooks.slack.com/services/REPLACE/ME"
    payload = {"text": message}
    try:
        response = requests.post(webhook_url, json=payload)
        response.raise_for_status()
    except Exception as e:
        print(f"Failed to send Slack alert: {e}")

@flow
def RunELT_Alert():
    try:
        run_ctas_mau_summary()
    except Exception as e:
        send_slack_alert.submit(f"RunELT_Alert failed: {str(e)}")
        raise

# Scheduling note: To schedule this flow daily, deploy with:
# prefect deployment build run_elt_error.py:RunELT_Alert -n daily_elt -s "0 0 * * *" --timezone UTC
if __name__ == "__main__":
    RunELT_Alert()