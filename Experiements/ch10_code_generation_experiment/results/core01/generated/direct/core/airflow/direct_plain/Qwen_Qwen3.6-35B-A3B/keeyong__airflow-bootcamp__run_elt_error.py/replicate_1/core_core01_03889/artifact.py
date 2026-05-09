from datetime import datetime, timedelta
from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.hooks.base import BaseHook
import logging
import os
import requests

logger = logging.getLogger(__name__)

SLACK_WEBHOOK_URL = os.environ.get(
    "SLACK_WEBHOOK_URL",
    "https://hooks.slack.com/services/T00000000/B00000000/XXXXXXXXXXXXXXXXXXXXXXXX"
)


def run_ctas_and_validate(**context):
    """
    Executes CTAS query on Snowflake, validates the output table,
    and raises an exception if validation fails.
    """
    # Fetch Snowflake connection details securely from Airflow connections
    conn = BaseHook.get_connection("snowflake_conn")
    extra = conn.extra_dejson

    import snowflake.connector as snowflake

    sf_conn = snowflake.connect(
        account=extra.get("account", "your_account"),
        user=conn.login,
        password=conn.password,
        database=extra.get("database", "ANALYTICS_DB"),
        schema=extra.get("schema", "ANALYTICS"),
        warehouse=extra.get("warehouse", "COMPUTE_WH"),
    )
    cursor = sf_conn.cursor()

    sql = """
    CREATE OR REPLACE TABLE analytics.mau_summary AS
    SELECT TO_VARCHAR(A.timestamp, 'YYYY-MM') AS month, COUNT(DISTINCT B.userid) AS mau
    FROM raw_data.session_timestamp A
    JOIN raw_data.user_session_channel B ON A.sessionid = B.sessionid
    GROUP BY 1;
    """
    logger.info("Executing CTAS query for mau_summary...")
    cursor.execute(sql)
    sf_conn.commit()

    # Validation: Check if table has data
    logger.info("Validating data in analytics.mau_summary...")
    cursor.execute("SELECT COUNT(*) FROM analytics.mau_summary")
    row_count = cursor.fetchone()[0]
    cursor.close()
    sf_conn.close()

    if row_count == 0:
        raise ValueError("Data validation failed: analytics.mau_summary is empty.")

    logger.info(f"Validation passed. Row count: {row_count}")


def send_slack_alert_on_failure(context):
    """Sends a Slack notification when a task fails."""
    ti = context["ti"]
    dag_id = context["dag"].dag_id
    task_id = context["task"].task_id
    execution_date = context["execution_date"]
    error = context.get("exception", "Unknown error")
    message = f"❌ *Airflow Alert*: DAG `{dag_id}` Task `{task_id}` failed on {execution_date}. Error: {error}"
    payload = {"text": message}
    try:
        requests.post(SLACK_WEBHOOK_URL, json=payload, timeout=10)
        logger.info("Slack alert sent successfully.")
    except Exception as e:
        logger.error(f"Failed to send Slack alert: {e}")


default_args = {
    "owner": "airflow",
    "depends_on_past": False,
    "email_on_failure": False,
    "email_on_retry": False,
    "retries": 1,
    "retry_delay": timedelta(minutes=5),
}

with DAG(
    dag_id="keeyong__airflow-bootcamp__run_elt_error",
    default_args=default_args,
    description="RunELT_Alert: Builds ELT tables using SQL CTAS with Snowflake, validates data, and sends Slack alerts on failures",
    schedule_interval="@daily",
    start_date=datetime(2025, 1, 10),
    catchup=False,
    on_failure_callback=send_slack_alert_on_failure,
    tags=["elt", "snowflake", "validation"],
) as dag:
    run_ctas_task = PythonOperator(
        task_id="runCTAS_mau_summary",
        python_callable=run_ctas_and_validate,
    )