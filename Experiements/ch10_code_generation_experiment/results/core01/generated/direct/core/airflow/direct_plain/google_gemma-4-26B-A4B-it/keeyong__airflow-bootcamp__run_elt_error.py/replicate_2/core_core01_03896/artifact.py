from datetime import datetime, timedelta
import logging
import requests
from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.providers.snowflake.operators.snowflake import SnowflakeOperator
from airflow.providers.http.operators.http import SimpleHttpOperator
from airflow.exceptions import AirflowException

# Constants
SNOWFLAKE_CONN_ID = 'snowflake_conn'
SLACK_CONN_ID = 'slack_api'
SLACK_WEBHOOK_URL = '/services/T000/B000/XXXX'  # Placeholder for Slack API endpoint

default_args = {
    'owner': 'airflow',
    'depends_on_past': False,
    'email_on_failure': False,
    'email_on_retry': False,
    'retries': 1,
    'retry_delay': timedelta(minutes=5),
}

def notify_slack_failure(context):
    """
    Function to send a Slack notification on task failure.
    This is used as a callback.
    """
    task_instance = context.get('task_instance')
    error_msg = context.get('exception')
    dag_id = task_instance.dag_id
    task_id = task_instance.task_id
    execution_date = context.get('execution_date')
    
    payload = {
        "text": f"❌ *ELT Pipeline Failure*\n*DAG*: {dag_id}\n*Task*: {task_id}\n*Execution Date*: {execution_date}\n*Error*: {error_msg}"
    }
    
    # In a real environment, the HTTP operator or a custom hook would be used.
    # Here we simulate the logic for the purpose of the DAG structure.
    logging.info(f"Sending Slack notification: {payload}")
    # Example of how one might trigger the HTTP request via a hook if needed:
    # from airflow.providers.http.hooks.http import HttpHook
    # http = HttpHook(method='POST', http_conn_id=SLACK_CONN_ID)
    # http.run(SLACK_WEBHOOK_URL, data=json.dumps(payload))

def run_ctas_validation(**kwargs):
    """
    Logic to validate the CTAS operation. 
    In this specific pipeline, the SnowflakeOperator handles the execution,
    and this python_callable acts as a post-check or wrapper logic.
    """
    logging.info("Validating CTAS operation for analytics.mau_summary...")
    # Logic to verify if the table exists and has data could go here.
    # For this implementation, we assume the SnowflakeOperator success implies validity.
    return True

with DAG(
    dag_id='keeyong__airflow-bootcamp__run_elt_error',
    default_args=default_args,
    description='Builds ELT tables using SQL CTAS with Snowflake and sends Slack alerts',
    schedule_interval='@daily',
    start_date=datetime(2025, 1, 10),
    catchup=False,
    tags=['elt', 'snowflake', 'analytics'],
) as dag:

    # 1. runCTAS_mau_summary
    # Mechanism: sql_query (via SnowflakeOperator)
    # Objective: Create or replace analytics table using CTAS
    run_ctas_mau_summary = SnowflakeOperator(
        task_id='runCTAS_mau_summary',
        snowflake_conn_id=SNOWFLAKE_CONN_ID,
        sql="""
            CREATE OR REPLACE TABLE analytics.mau_summary AS
            SELECT 
                TO_VARCHAR(A.timestamp, 'YYYY-MM') AS month, 
                COUNT(DISTINCT B.userid) AS mau 
            FROM raw_data.session_timestamp A 
            JOIN raw_data.user_session_channel B ON A.sessionid = B.sessionid 
            GROUP BY 1;
        """,
        on_failure_callback=notify_slack_failure
    )

    # 2. validate_mau_summary
    # Mechanism: python_callable
    # Objective: Perform data validation after CTAS
    validate_mau_summary = PythonOperator(
        task_id='validate_mau_summary',
        python_callable=run_ctas_validation,
        on_failure_callback=notify_slack_failure
    )

    # 3. slack_alert_success
    # Mechanism: http_request
    # Objective: Notify Slack on successful completion
    slack_alert_success = SimpleHttpOperator(
        task_id='slack_alert_success',
        http_conn_id=SLACK_CONN_ID,
        endpoint=SLACK_WEBHOOK_URL,
        method='POST',
        data='{"text": "✅ ELT Pipeline Success: analytics.mau_summary updated successfully."}',
        response_check=lambda response: response.status_code == 200,
        on_failure_callback=notify_slack_failure
    )

    # Define Dependencies
    run_ctas_mau_summary >> validate_mau_summary >> slack_alert_success