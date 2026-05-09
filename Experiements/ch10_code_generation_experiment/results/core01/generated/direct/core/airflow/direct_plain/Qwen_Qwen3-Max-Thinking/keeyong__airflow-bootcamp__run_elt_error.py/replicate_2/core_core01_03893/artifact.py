from datetime import datetime, timedelta
from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.providers.snowflake.hooks.snowflake import SnowflakeHook
from airflow.providers.slack.hooks.slack_webhook import SlackWebhookHook
import logging

default_args = {
    'owner': 'keeyong',
    'depends_on_past': False,
    'email_on_failure': False,
    'email_on_retry': False,
    'retries': 1,
    'retry_delay': timedelta(minutes=5),
}

def run_ctas_mau_summary(**context):
    """
    Creates analytics.mau_summary table via CTAS in Snowflake.
    Validates row count after creation and raises exception if empty.
    """
    snowflake_conn_id = 'snowflake_conn'
    hook = SnowflakeHook(snowflake_conn_id=snowflake_conn_id)
    sql = """
    CREATE OR REPLACE TABLE analytics.mau_summary AS
    SELECT 
        TO_VARCHAR(A.timestamp, 'YYYY-MM') AS month, 
        COUNT(DISTINCT B.userid) AS mau 
    FROM raw_data.session_timestamp A 
    JOIN raw_data.user_session_channel B 
        ON A.sessionid = B.sessionid 
    GROUP BY 1;
    """
    hook.run(sql)

    # Validate that the table has data
    validation_sql = "SELECT COUNT(*) FROM analytics.mau_summary;"
    result = hook.get_first(validation_sql)
    row_count = result[0] if result else 0

    if row_count == 0:
        raise ValueError("CTAS completed but analytics.mau_summary has zero rows.")

def send_slack_alert_on_failure(context):
    """
    Sends a Slack alert when the DAG fails.
    Assumes SLACK_WEBHOOK_URL is set in Airflow connections or environment.
    """
    slack_webhook_conn_id = 'slack_webhook_default'  # Adjust if using a different conn_id
    try:
        slack_hook = SlackWebhookHook(slack_webhook_conn_id=slack_webhook_conn_id)
        message = (
            f":red_circle: DAG Failed\n"
            f"*DAG*: {context['dag'].dag_id}\n"
            f"*Task*: {context['task'].task_id}\n"
            f"*Execution Time*: {context['execution_date']}\n"
            f"*Log URL*: {context['task_instance'].log_url}"
        )
        slack_hook.send(text=message)
    except Exception as e:
        logging.error(f"Failed to send Slack alert: {e}")

with DAG(
    dag_id='keeyong__airflow-bootcamp__run_elt_error.py',
    default_args=default_args,
    description='RunELT_Alert: Builds ELT tables using SQL CTAS with Snowflake, validates data, and sends Slack alerts on failures',
    schedule_interval='@daily',
    start_date=datetime(2025, 1, 10),
    catchup=False,
    on_failure_callback=send_slack_alert_on_failure,
    tags=['elt', 'snowflake', 'alert'],
) as dag:

    run_ctas_mau_summary_task = PythonOperator(
        task_id='runCTAS_mau_summary',
        python_callable=run_ctas_mau_summary,
    )

    run_ctas_mau_summary_task