import os
from datetime import datetime, timedelta
from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.hooks.base import BaseHook
import snowflake.connector
import requests
import logging

logger = logging.getLogger(__name__)

default_args = {
    'owner': 'airflow',
    'depends_on_past': False,
    'email_on_failure': False,
    'email_on_retry': False,
    'retries': 1,
    'retry_delay': timedelta(minutes=5),
}

def run_ctas_mau_summary(**kwargs):
    """Create or replace analytics table using CTAS with validation."""
    hook = BaseHook.get_connection('snowflake_conn')
    conn = snowflake.connector.connect(
        user=hook.login,
        password=hook.password,
        account=hook.host,
        warehouse=hook.extra_dejson.get('warehouse', 'COMPUTE_WH'),
        database=hook.extra_dejson.get('database', 'ANALYTICS'),
        schema=hook.extra_dejson.get('schema', 'ANALYTICS')
    )
    cursor = conn.cursor()
    sql = (
        "SELECT TO_VARCHAR(A.timestamp, 'YYYY-MM') AS month, "
        "COUNT(DISTINCT B.userid) AS mau "
        "FROM raw_data.session_timestamp A "
        "JOIN raw_data.user_session_channel B ON A.sessionid = B.sessionid "
        "GROUP BY 1"
    )
    cursor.execute(f"CREATE OR REPLACE TABLE analytics.mau_summary AS ({sql})")
    conn.commit()
    cursor.close()
    conn.close()

def validate_mau_summary(**kwargs):
    """Validate that the generated table contains data."""
    hook = BaseHook.get_connection('snowflake_conn')
    conn = snowflake.connector.connect(
        user=hook.login,
        password=hook.password,
        account=hook.host,
        warehouse=hook.extra_dejson.get('warehouse', 'COMPUTE_WH'),
        database=hook.extra_dejson.get('database', 'ANALYTICS'),
        schema=hook.extra_dejson.get('schema', 'ANALYTICS')
    )
    cursor = conn.cursor()
    cursor.execute("SELECT COUNT(*) FROM analytics.mau_summary")
    row_count = cursor.fetchone()[0]
    if row_count == 0:
        raise ValueError("Data validation failed: analytics.mau_summary is empty.")
    cursor.close()
    conn.close()

def send_slack_alert(context):
    """Send Slack notification on task failure."""
    ti = context['ti']
    if ti.state == 'failed':
        slack_webhook_url = os.environ.get("SLACK_WEBHOOK_URL", "https://hooks.slack.com/services/PLACEHOLDER/WEBHOOK")
        payload = {
            "text": f"Alert: DAG {ti.dag_id} task {ti.task_id} failed on run {ti.run_id}."
        }
        try:
            requests.post(slack_webhook_url, json=payload)
        except Exception as e:
            logger.error(f"Failed to send Slack alert: {e}")

with DAG(
    dag_id='keeyong__airflow-bootcamp__run_elt_error',
    schedule_interval='@daily',
    start_date=datetime(2025, 1, 10),
    catchup=False,
    default_args=default_args,
    on_failure_callback=send_slack_alert,
    tags=['elt', 'snowflake', 'slack'],
) as dag:

    run_ctas_task = PythonOperator(
        task_id='runCTAS_mau_summary',
        python_callable=run_ctas_mau_summary,
    )

    validate_task = PythonOperator(
        task_id='validate_mau_summary',
        python_callable=validate_mau_summary,
    )

    run_ctas_task >> validate_task