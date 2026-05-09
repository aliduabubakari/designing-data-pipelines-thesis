from datetime import datetime, timedelta
from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.providers.snowflake.hooks.snowflake import SnowflakeHook
from airflow.providers.slack.hooks.slack_webhook import SlackWebhookHook
import logging

# Default arguments for the DAG
default_args = {
    'owner': 'airflow',
    'depends_on_past': False,
    'email_on_failure': False,
    'email_on_retry': False,
    'retries': 1,
    'retry_delay': timedelta(minutes=5),
}

def run_ctas_mau_summary(**context):
    """
    Executes a CTAS (Create Table As Select) in Snowflake to build the mau_summary table.
    Validates that the resulting table has at least one row; otherwise raises an exception
    to trigger failure alerting.
    """
    hook = SnowflakeHook(snowflake_conn_id='snowflake_conn')
    sql_ctas = """
        CREATE OR REPLACE TABLE analytics.temp_mau_summary AS
        SELECT TO_VARCHAR(A.timestamp, 'YYYY-MM') AS month,
               COUNT(DISTINCT B.userid) AS mau
        FROM raw_data.session_timestamp A
        JOIN raw_data.user_session_channel B ON A.sessionid = B.sessionid
        GROUP BY 1;
    """
    sql_swap = "CREATE OR REPLACE TABLE analytics.mau_summary AS SELECT * FROM analytics.temp_mau_summary;"
    sql_validate = "SELECT COUNT(*) FROM analytics.temp_mau_summary;"

    # Execute CTAS into temp table
    hook.run(sql_ctas)

    # Validate temp table has data
    result = hook.get_first(sql_validate)
    row_count = result[0] if result else 0
    if row_count == 0:
        raise ValueError("Validation failed: temp_mau_summary is empty after CTAS.")

    # Swap temp table into final table
    hook.run(sql_swap)

    logging.info(f"Successfully created analytics.mau_summary with {row_count} rows.")

def send_slack_alert_on_failure(context):
    """
    Sends a Slack alert when the DAG run fails.
    """
    slack_msg = f"""
        :red_circle: DAG Failed.
        *Task*: {context.get('task_instance').task_id}
        *Dag*: {context.get('task_instance').dag_id}
        *Execution Time*: {context.get('execution_date')}
        *Log Url*: {context.get('task_instance').log_url}
    """
    try:
        slack_hook = SlackWebhookHook(slack_webhook_conn_id='slack_conn')
        slack_hook.send(text=slack_msg)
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
    tags=['elt', 'snowflake', 'alerting'],
) as dag:

    run_ctas_mau_summary_task = PythonOperator(
        task_id='runCTAS_mau_summary',
        python_callable=run_ctas_mau_summary,
        provide_context=True,
    )

    run_ctas_mau_summary_task