import datetime
from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.providers.snowflake.operators.snowflake import SnowflakeOperator
from airflow.providers.snowflake.hooks.snowflake import SnowflakeHook
from airflow.operators.email import EmailOperator
from airflow.utils.email import send_email
import logging

default_args = {
    'owner': 'airflow',
    'start_date': datetime.datetime(2025, 1, 10),
    'retries': 1,
    'retry_delay': datetime.timedelta(minutes=5),
}

def run_ctas_mau_summary():
    hook = SnowflakeHook(snowflake_conn_id='snowflake_conn')
    sql = """
    CREATE OR REPLACE TABLE analytics.mau_summary AS
    SELECT 
        TO_VARCHAR(A.timestamp, 'YYYY-MM') AS month, 
        COUNT(DISTINCT B.userid) AS mau 
    FROM raw_data.session_timestamp A 
    JOIN raw_data.user_session_channel B ON A.sessionid = B.sessionid 
    GROUP BY 1;
    """
    hook.run(sql)

def validate_data():
    hook = SnowflakeHook(snowflake_conn_id='snowflake_conn')
    sql = "SELECT COUNT(*) FROM analytics.mau_summary;"
    result = hook.get_first(sql)[0]
    if result == 0:
        raise ValueError("Data validation failed: mau_summary table is empty")
    logging.info("Data validation passed: mau_summary table has data")

def send_slack_alert_on_failure(context):
    # This would be implemented with Slack webhook in production
    # For now, we'll log the error and send email as fallback
    dag_run = context.get('dag_run')
    task_instance = context.get('task_instance')
    error = context.get('exception')
    
    logging.error(f"Task {task_instance.task_id} failed with error: {error}")
    
    # Email fallback notification
    send_email(
        to='admin@example.com',
        subject=f'Airflow Alert: DAG {dag_run.dag_id} Failed',
        html_content=f"""
        <h3>DAG Run Failed</h3>
        <p><strong>DAG:</strong> {dag_run.dag_id}</p>
        <p><strong>Task:</strong> {task_instance.task_id}</p>
        <p><strong>Error:</strong> {error}</p>
        <p><strong>Execution Date:</strong> {dag_run.execution_date}</p>
        """
    )

with DAG(
    'RunELT_Alert',
    default_args=default_args,
    description='Builds ELT tables using SQL CTAS with Snowflake, validates data, and sends alerts on failures',
    schedule_interval='@daily',
    catchup=False,
    on_failure_callback=send_slack_alert_on_failure,
) as dag:

    run_ctas_task = PythonOperator(
        task_id='runCTAS_mau_summary',
        python_callable=run_ctas_mau_summary,
    )

    validate_data_task = PythonOperator(
        task_id='validate_data',
        python_callable=validate_data,
    )

    run_ctas_task >> validate_data_task