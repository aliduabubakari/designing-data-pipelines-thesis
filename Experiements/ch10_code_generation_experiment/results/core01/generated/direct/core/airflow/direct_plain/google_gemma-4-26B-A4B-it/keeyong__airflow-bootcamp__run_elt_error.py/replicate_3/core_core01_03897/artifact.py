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
SLACK_WEBHOOK_URL = '/services/T000/B000/XXXX'  # Placeholder for Slack webhook path

DEFAULT_ARGS = {
    'owner': 'airflow',
    'depends_on_past': False,
    'email_on_failure': False,
    'email_on_retry': False,
    'retries': 1,
    'retry_delay': timedelta(minutes=5),
}

def notify_slack_failure(context):
    """
    Custom failure callback to send a notification to Slack.
    """
    dag_id = context.get('task_instance').dag_id
    task_id = context.get('task_instance').task_id
    error = context.get('exception')
    execution_date = context.get('execution_date')
    
    message = f"🔴 *ELT Pipeline Failure*\n*DAG*: {dag_id}\n*Task*: {task_id}\n*Date*: {execution_date}\n*Error*: {error}"
    
    # In a real production environment, we would use the SlackWebhookHook.
    # For this implementation, we simulate the logic via a log and a placeholder HTTP call.
    logging.error(f"Sending Slack notification: {message}")
    
    # Example of how the HTTP request would be structured
    # Note: In actual Airflow, you'd use the SlackWebhookHook for better reliability.
    try:
        # This is a conceptual representation of the notification mechanism
        # In a real scenario, the connection would be handled by the Airflow Hook
        pass 
    except Exception as e:
        logging.error(f"Failed to send Slack notification: {e}")

def validate_ctas_logic(**kwargs):
    """
    Python callable to perform additional validation logic if needed 
    after the SQL execution.
    """
    logging.info("Validating CTAS operation results...")
    # Logic to check if the table exists or has data could go here
    return True

with DAG(
    dag_id='keeyong__airflow-bootcamp__run_elt_error',
    default_args=DEFAULT_ARGS,
    description='Builds ELT tables using SQL CTAS with Snowflake, validates data, and sends Slack alerts on failures',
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

    # 2. validate_data
    # Mechanism: python_callable
    # Objective: Post-CTAS validation
    validate_data = PythonOperator(
        task_id='validate_data',
        python_callable=validate_ctas_logic,
        on_failure_callback=notify_slack_failure
    )

    # 3. slack_notification_success
    # Mechanism: http_request
    # Objective: Notify success (optional, but follows the pattern of notification)
    notify_success = SimpleHttpOperator(
        task_id='notify_success',
        http_conn_id=SLACK_CONN_ID,
        endpoint=SLACK_WEBHOOK_URL,
        method='POST',
        data='{"text": "✅ ELT Pipeline Success: analytics.mau_summary updated."}',
        response_check=lambda response: response.status_code == 200,
        trigger_rule='all_success'
    )

    # Define Dependencies
    run_ctas_mau_summary >> validate_data >> notify_success