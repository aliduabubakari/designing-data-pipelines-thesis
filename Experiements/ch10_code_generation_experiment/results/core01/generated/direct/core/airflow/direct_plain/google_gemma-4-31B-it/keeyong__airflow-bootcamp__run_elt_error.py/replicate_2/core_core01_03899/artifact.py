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

def notify_failure(context):
    """
    Callback function to send Slack notification on task failure.
    """
    exception = context.get('exception')
    task_id = context.get('task_instance').task_id
    dag_id = context.get('task_instance').dag_id
    execution_date = context.get('execution_date')
    
    slack_msg = (
        f":red_circle: *Airflow Task Failure*\n"
        f"*DAG*: {dag_id}\n"
        f"*Task*: {task_id}\n"
        f"*Execution Date*: {execution_date}\n"
        f"*Error*: {exception}"
    )
    
    # Using SlackAPIPostOperator logic within a callback
    # Note: In a real environment, ensure 'slack_conn_id' is configured in Airflow Connections
    try:
        slack_op = SlackAPIPostOperator(
            task_id='slack_notification',
            slack_conn_id='slack_conn',
            text=slack_msg
        )
        slack_op.execute(context=context)
    except Exception as e:
        logging.error(f"Failed to send Slack notification: {str(e)}")

with DAG(
    dag_id='keeyong__airflow-bootcamp__run_elt_error',
    name='RunELT_Alert',
    default_args=default_args,
    description='Builds ELT tables using SQL CTAS with Snowflake, validates data, and sends Slack alerts on failures',
    schedule_interval='@daily',
    start_date=datetime(2025, 1, 10),
    catchup=False,
    on_failure_callback=notify_failure,
    tags=['elt', 'snowflake', 'analytics'],
) as dag:

    # The pipeline description specifies a python_callable for runCTAS, 
    # but the mechanism is a SQL query against Snowflake.
    # We use SnowflakeOperator for the CTAS operation as it is the standard for sql_query mechanism.
    
    runCTAS_mau_summary = SnowflakeOperator(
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
        # Parameters mapped from the pipeline description
        params={
            'schema': 'analytics',
            'table': 'mau_summary'
        }
    )

    # Linear Topology: Only one main step defined in the control flow
    runCTAS_mau_summary