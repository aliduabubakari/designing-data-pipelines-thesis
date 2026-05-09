"""
Airflow DAG: RunELT_Alert
Purpose: Builds ELT tables using SQL CTAS with Snowflake, validates data, and sends Slack alerts on failures
Pipeline ID: keeyong__airflow-bootcamp__run_elt_error.py
"""

from datetime import datetime, timedelta
from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.providers.snowflake.hooks.snowflake import SnowflakeHook
import logging


def run_ctas_mau_summary(**context):
    """
    Create or replace analytics.mau_summary table using CTAS with validation.
    Executes SQL against Snowflake to aggregate monthly active users.
    """
    snowflake_hook = SnowflakeHook(snowflake_conn_id='snowflake_conn')
    
    ctas_sql = """
    CREATE OR REPLACE TABLE analytics.mau_summary AS
    SELECT 
        TO_VARCHAR(A.timestamp, 'YYYY-MM') AS month, 
        COUNT(DISTINCT B.userid) AS mau 
    FROM raw_data.session_timestamp A 
    JOIN raw_data.user_session_channel B 
        ON A.sessionid = B.sessionid 
    GROUP BY 1;
    """
    
    logging.info("Starting CTAS operation for analytics.mau_summary")
    snowflake_hook.run(ctas_sql)
    logging.info("CTAS operation completed successfully")
    
    validation_sql = "SELECT COUNT(*) FROM analytics.mau_summary;"
    count_result = snowflake_hook.get_first(validation_sql)
    
    row_count = count_result[0] if count_result else 0
    
    if row_count > 0:
        logging.info(f"Data validation passed. Row count: {row_count}")
    else:
        raise ValueError("Data validation failed: No rows in analytics.mau_summary")
    
    return {'row_count': row_count, 'status': 'success'}


def send_slack_failure_notification(context):
    """
    Send Slack notification when a task fails.
    Logs failure details and triggers Slack webhook alert.
    """
    dag_id = context['dag'].dag_id
    task_id = context['task_instance'].task_id
    execution_date = context['execution_date']
    exception = context.get('exception', 'Unknown error')
    log_url = context.get('task_instance').log_url
    
    failure_message = (
        f":red_circle: *Airflow Task Failed*\n"
        f"*DAG*: {dag_id}\n"
        f"*Task*: {task_id}\n"
        f"*Execution Date*: {execution_date}\n"
        f"*Exception*: {exception}\n"
        f"*Log URL*: {log_url}"
    )
    
    logging.error(failure_message)
    
    # In production, configure Slack webhook connection and use:
    # from airflow.providers.slack.operators.slack_webhook import SlackWebhookOperator
    # slack_alert = SlackWebhookOperator(
    #     task_id='slack_failure_alert',
    #     http_conn_id='slack_webhook_conn',
    #     message=failure_message,
    #     trigger_rule='all_done',
    # )
    # slack_alert.execute(context=context)
    
    return failure_message


default_args = {
    'owner': 'keeyong',
    'depends_on_past': False,
    'email_on_failure': False,
    'email_on_retry': False,
    'retries': 1,
    'retry_delay': timedelta(minutes=5),
    'on_failure_callback': send_slack_failure_notification,
}

with DAG(
    dag_id='run_elt_alert',
    default_args=default_args,
    description='Builds ELT tables using SQL CTAS with Snowflake, validates data, and sends Slack alerts on failures',
    schedule_interval='@daily',
    start_date=datetime(2025, 1, 10),
    catchup=False,
    tags=['elt', 'snowflake', 'analytics', 'mau'],
) as dag:
    
    run_ctas_mau_summary_task = PythonOperator(
        task_id='runCTAS_mau_summary',
        python_callable=run_ctas_mau_summary,
    )