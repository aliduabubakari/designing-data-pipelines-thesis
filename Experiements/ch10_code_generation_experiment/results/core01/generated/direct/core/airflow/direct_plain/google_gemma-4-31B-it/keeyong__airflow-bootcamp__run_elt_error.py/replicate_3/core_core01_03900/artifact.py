from datetime import datetime, timedelta
import logging

from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.providers.snowflake.operators.snowflake import SnowflakeOperator
from airflow.providers.slack.operators.slack import SlackAPIPostOperator

# Default arguments for the DAG
default_args = {
    'owner': 'airflow',
    'depends_on_past': False,
    'email_on_failure': False,
    'email_on_retry': False,
    'retries': 1,
    'retry_delay': timedelta(minutes=5),
}

def slack_failure_notification(context):
    """
    Callback function to send a Slack notification on task failure.
    """
    exception = context.get('exception')
    task_id = context.get('task_instance').task_id
    dag_id = context.get('task_instance').dag_id
    execution_date = context.get('execution_date')
    
    message = (
        f"🔴 *Task Failed*\n"
        f"*DAG*: {dag_id}\n"
        f"*Task*: {task_id}\n"
        f"*Execution Date*: {execution_date}\n"
        f"*Error*: {exception}"
    )
    
    # Using SlackAPIPostOperator logic within a callback
    slack_alert = SlackAPIPostOperator(
        task_id='slack_alert_failure',
        slack_conn_id='slack_conn',
        text=message,
        channel='#alerts'
    )
    return slack_alert.execute(context=context)

with DAG(
    dag_id='keeyong__airflow-bootcamp__run_elt_error',
    name='RunELT_Alert',
    default_args=default_args,
    description='Builds ELT tables using SQL CTAS with Snowflake, validates data, and sends Slack alerts on failures',
    schedule_interval='@daily',
    start_date=datetime(2025, 1, 10),
    catchup=False,
    on_failure_callback=slack_failure_notification,
    tags=['elt', 'snowflake', 'analytics'],
) as dag:

    # Step 1: runCTAS_mau_summary
    # Objective: Create or replace analytics table using CTAS
    # Mechanism: sql_query (via SnowflakeOperator)
    # Inputs: raw_data.session_timestamp, raw_data.user_session_channel
    # Outputs: analytics.mau_summary
    run_ctas_mau_summary = SnowflakeOperator(
        task_id='runCTAS_mau_summary',
        snowflake_conn_id='snowflake_conn',
        sql="""
            CREATE OR REPLACE TABLE analytics.mau_summary AS
            SELECT 
                TO_VARCHAR(A.timestamp, 'YYYY-MM') AS month, 
                COUNT(DISTINCT B.userid) AS mau 
            FROM raw_data.session_timestamp A 
            JOIN raw_data.user_session_channel B ON A.sessionid = B.sessionid 
            GROUP BY 1;
        """,
    )

    # The pipeline is described as linear with a single primary step.
    # If further validation steps were added, they would follow here.
    
    run_ctas_mau_summary