import os
import requests
import snowflake.connector
from prefect import flow, task

# Schedule: @daily, start date 2025-01-10, catchup false.
# To deploy with scheduling, use: prefect deployment build run_elt_alert -n "run-elt-alert" -s "cron" -c "0 0 * * *" --start-date 2025-01-10 --no-catchup

@task
def runCTAS_mau_summary():
    """
    Executes CTAS to create/replace analytics.mau_summary and validates row count.
    Sends Slack alert on any failure.
    """
    # Step parameters (from pipeline description)
    schema = 'analytics'
    table = 'mau_summary'
    sql = """SELECT TO_VARCHAR(A.timestamp, 'YYYY-MM') AS month, COUNT(DISTINCT B.userid) AS mau 
             FROM raw_data.session_timestamp A 
             JOIN raw_data.user_session_channel B ON A.sessionid = B.sessionid 
             GROUP BY 1"""
    full_sql = f"CREATE OR REPLACE TABLE {schema}.{table} AS {sql}"

    # Snowflake connection configuration from environment variables
    snowflake_config = {
        'account': os.getenv('SNOWFLAKE_ACCOUNT'),
        'user': os.getenv('SNOWFLAKE_USER'),
        'password': os.getenv('SNOWFLAKE_PASSWORD'),
        'warehouse': os.getenv('SNOWFLAKE_WAREHOUSE'),
        'database': os.getenv('SNOWFLAKE_DATABASE'),
        'schema': os.getenv('SNOWFLAKE_SCHEMA', 'raw_data')
    }

    conn = None
    try:
        # Connect and execute CTAS
        conn = snowflake.connector.connect(**snowflake_config)
        cur = conn.cursor()
        cur.execute(full_sql)
        
        # Validation: ensure table has at least one row
        cur.execute(f"SELECT COUNT(*) FROM {schema}.{table}")
        count = cur.fetchone()[0]
        if count == 0:
            raise ValueError(f"Validation failed: {schema}.{table} has 0 rows after CTAS.")
            
    except Exception as e:
        # Send Slack alert if webhook configured
        slack_webhook_url = os.getenv('SLACK_WEBHOOK_URL')
        if slack_webhook_url:
            message = f"Pipeline `runCTAS_mau_summary` failed: {str(e)}"
            try:
                requests.post(slack_webhook_url, json={"text": message}, timeout=10)
            except Exception as slack_err:
                print(f"Failed to send Slack alert: {slack_err}")
        raise  # Re-raise original exception to fail task
    finally:
        if conn:
            conn.close()

@flow
def run_elt_alert():
    runCTAS_mau_summary()

if __name__ == '__main__':
    run_elt_alert()