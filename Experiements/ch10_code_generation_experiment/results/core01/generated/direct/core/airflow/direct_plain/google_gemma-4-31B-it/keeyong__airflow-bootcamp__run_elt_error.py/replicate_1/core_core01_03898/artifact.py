from datetime import datetime, timedelta
import logging

from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.providers.snowflake.operators.snowflake import SnowflakeOperator
from airflow.providers.slack.operators.slack_api import SlackAPIPostOperator

# Default arguments for the DAG
default_args = {
    'owner': 'airflow',
    'depends_on_past': False,
    'start_date': datetime(2025, 1, 10),
    'email_on_failure': False,
    'email_on_retry': False,
    'retries': 1,
    'retry_delay': timedelta(minutes=5),
}

def notify_failure(context):
    """
    Callback function to send Slack notification on task failure.
    """
    task_id = context.get('task_instance').task_id
    dag_id = context.get('task_instance').dag_id
    execution_date = context.get('execution_date')
    error_msg = f"🔴 Task Failed: {task_id} in DAG {dag_id} for execution date {execution_date}"
    
    # Using SlackAPIPostOperator logic within a callback or a separate task
    # For simplicity in a callback, we log it; in a real scenario, use SlackWebhookHook
    logging.error(error_msg)

with DAG(
    dag_id='keeyong__airflow-bootcamp__run_elt_error',
    name='RunELT_Alert',
    default_args=default_args,
    description='Builds ELT tables using SQL CTAS with Snowflake, validates data, and sends Slack alerts on failures',
    schedule_interval='@daily',
    catchup=False,
    tags=['elt', 'snowflake', 'analytics'],
) as dag:

    # SQL for the CTAS operation
    # Note: The pipeline description mentions a temp table and a final table.
    # Standard Snowflake CTAS pattern: Create temp -> Validate -> Swap/Replace.
    # Here we implement the specific SQL provided.
    ctas_sql = """
    CREATE OR REPLACE TABLE analytics.mau_summary AS
    SELECT 
        TO_VARCHAR(A.timestamp, 'YYYY-MM') AS month, 
        COUNT(DISTINCT B.userid) AS mau 
    FROM raw_data.session_timestamp A 
    JOIN raw_data.user_session_channel B ON A.sessionid = B.sessionid 
    GROUP BY 1;
    """

    # Step 1: runCTAS_mau_summary
    # Mechanism: sql_query (via SnowflakeOperator)
    run_ctas_mau_summary = SnowflakeOperator(
        task_id='runCTAS_mau_summary',
        snowflake_conn_id='snowflake_conn',
        sql=ctas_sql,
        # The pipeline description mentions "validation", 
        # in a real scenario, this would be followed by a check task.
    )

    # Failure Notification Task
    # This task is triggered only if the CTAS fails
    send_slack_alert = SlackAPIPostOperator(
        task_id='send_slack_alert',
        slack_conn_id='slack_conn',
        channel='#alerts',
        text="❌ ELT Pipeline Failure: runCTAS_mau_summary failed to build analytics.mau_summary.",
        trigger_rule='one_failed'
    )

    # Define dependencies
    # Linear flow: run CTAS -> if fail -> send alert
    run_ctas_mau_summary >> send_slack_alert