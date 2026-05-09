"""
RunELT_Alert DAG

Builds ELT tables using SQL CTAS with Snowflake, validates data,
and sends Slack alerts on failures.

Pipeline ID: keeyong__airflow-bootcamp__run_elt_error.py
"""

from datetime import datetime, timedelta
from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.providers.snowflake.hooks.snowflake import SnowflakeHook
from airflow.providers.slack.hooks.slack_webhook import SlackWebhookHook
from airflow.models import Variable
import logging

# Default arguments for the DAG
default_args = {
    'owner': 'keeyong',
    'depends_on_past': False,
    'email_on_failure': False,
    'email_on_retry': False,
    'retries': 1,
    'retry_delay': timedelta(minutes=5),
}

# SQL query for CTAS operation
CTAS_SQL = """
CREATE OR REPLACE TABLE analytics.mau_summary AS
SELECT 
    TO_VARCHAR(A.timestamp, 'YYYY-MM') AS month,
    COUNT(DISTINCT B.userid) AS mau
FROM raw_data.session_timestamp A
JOIN raw_data.user_session_channel B ON A.sessionid = B.sessionid
GROUP BY 1;
"""


def send_slack_failure_notification(**context):
    """
    Send Slack notification when a task fails.
    
    Uses Slack webhook to send failure alerts with task details.
    """
    task_instance = context.get('task_instance')
    dag_id = context['dag'].dag_id
    task_id = task_instance.task_id
    exception = context.get('exception', 'Unknown error')
    execution_date = context['execution_date']
    
    message = (
        f":red_circle: *ELT Pipeline Failed*\n"
        f"*DAG*: {dag_id}\n"
        f"*Task*: {task_id}\n"
        f"*Execution Date*: {execution_date}\n"
        f"*Error*: {str(exception)}"
    )
    
    logging.error(f"Task failure: {message}")
    
    # Send Slack notification if webhook is configured
    try:
        slack_webhook_conn = Variable.get('slack_webhook_conn', default_var='slack_webhook')
        slack_hook = SlackWebhookHook(
            http_conn_id=slack_webhook_conn,
            message=message,
        )
        slack_hook.execute()
        logging.info("Slack failure notification sent successfully")
    except Exception as e:
        logging.warning(f"Could not send Slack notification: {e}")


def run_ctas_mau_summary(**context):
    """
    Create or replace analytics.mau_summary table using CTAS.
    
    Inputs:
        - raw_data.session_timestamp (source table with session timestamps)
        - raw_data.user_session_channel (source table linking users to sessions)
    
    Outputs:
        - analytics.mau_summary (Monthly Active Users summary table)
    
    Parameters:
        - schema: analytics
        - table: mau_summary
    """
    hook = SnowflakeHook(snowflake_conn_id='snowflake_conn')
    
    logging.info("Starting CTAS operation for analytics.mau_summary")
    logging.info("Source tables: raw_data.session_timestamp, raw_data.user_session_channel")
    
    # Execute CTAS
    hook.run(CTAS_SQL)
    logging.info("CTAS operation completed successfully")
    
    return 'analytics.mau_summary'


def validate_mau_summary(**context):
    """
    Validate the mau_summary table has data after CTAS operation.
    
    Raises:
        ValueError: If the table is empty
    """
    hook = SnowflakeHook(snowflake_conn_id='snowflake_conn')
    
    validation_sql = "SELECT COUNT(*) FROM analytics.mau_summary"
    result = hook.get_first(validation_sql)
    row_count = result[0]
    
    logging.info(f"Validation query returned {row_count} rows")
    
    if row_count == 0:
        raise ValueError("Validation failed: analytics.mau_summary is empty after CTAS operation")
    
    logging.info(f"Validation passed. Table analytics.mau_summary contains {row_count} rows")
    return row_count


with DAG(
    dag_id='run_elt_alert',
    default_args=default_args,
    description='ELT tables using SQL CTAS with Snowflake, validation, and Slack alerts',
    schedule_interval='@daily',
    start_date=datetime(2025, 1, 10),
    catchup=False,
    tags=['elt', 'snowflake', 'analytics', 'mau'],
) as dag:
    
    # Task 1: Run CTAS to create mau_summary table
    run_ctas_task = PythonOperator(
        task_id='runCTAS_mau_summary',
        python_callable=run_ctas_mau_summary,
        on_failure_callback=send_slack_failure_notification,
    )
    
    # Task 2: Validate the created table
    validate_task = PythonOperator(
        task_id='validate_mau_summary',
        python_callable=validate_mau_summary,
        on_failure_callback=send_slack_failure_notification,
    )
    
    # Define task dependencies (linear topology)
    run_ctas_task >> validate_task