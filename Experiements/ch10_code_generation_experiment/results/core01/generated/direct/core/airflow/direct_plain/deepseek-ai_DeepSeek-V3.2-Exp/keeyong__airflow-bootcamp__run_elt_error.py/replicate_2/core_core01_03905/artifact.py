from datetime import datetime, timedelta
from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.operators.email import EmailOperator
from airflow.providers.snowflake.operators.snowflake import SnowflakeOperator
from airflow.providers.snowflake.hooks.snowflake import SnowflakeHook
from airflow.providers.http.operators.http import SimpleHttpOperator
from airflow.providers.http.sensors.http import HttpSensor
import json

default_args = {
    'owner': 'keeyong',
    'depends_on_past': False,
    'email_on_failure': False,
    'email_on_retry': False,
    'retries': 1,
    'retry_delay': timedelta(minutes=5),
}

def run_ctas_mau_summary():
    """
    Create or replace analytics.mau_summary table using CTAS
    """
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
    
    hook = SnowflakeHook(snowflake_conn_id='snowflake_conn')
    connection = hook.get_conn()
    cursor = connection.cursor()
    try:
        cursor.execute(sql)
        connection.commit()
    finally:
        cursor.close()
        connection.close()

def validate_mau_summary():
    """
    Validate the created table has data
    """
    sql = "SELECT COUNT(*) FROM analytics.mau_summary;"
    
    hook = SnowflakeHook(snowflake_conn_id='snowflake_conn')
    connection = hook.get_conn()
    cursor = connection.cursor()
    try:
        cursor.execute(sql)
        result = cursor.fetchone()
        count = result[0] if result else 0
        
        if count == 0:
            raise ValueError("Table analytics.mau_summary is empty!")
            
        print(f"Validation passed: {count} rows found in analytics.mau_summary")
    finally:
        cursor.close()
        connection.close()

def send_slack_alert(context):
    """
    Send Slack alert on failure
    """
    dag_id = context['dag'].dag_id
    task_id = context['task_instance'].task_id
    execution_date = context['execution_date']
    error_message = context.get('exception', 'Unknown error')
    
    message = {
        "text": f"❌ Airflow DAG Failure Alert\n"
                f"*DAG:* {dag_id}\n"
                f"*Task:* {task_id}\n"
                f"*Execution Time:* {execution_date}\n"
                f"*Error:* {error_message}"
    }
    
    return json.dumps(message)

with DAG(
    dag_id='keeyong__airflow-bootcamp__run_elt_error',
    default_args=default_args,
    description='Builds ELT tables using SQL CTAS with Snowflake, validates data, and sends Slack alerts on failures',
    schedule_interval='@daily',
    start_date=datetime(2025, 1, 10),
    catchup=False,
    tags=['elt', 'snowflake', 'analytics'],
) as dag:

    create_mau_summary = PythonOperator(
        task_id='runCTAS_mau_summary',
        python_callable=run_ctas_mau_summary,
    )

    validate_data = PythonOperator(
        task_id='validate_mau_summary',
        python_callable=validate_mau_summary,
    )

    send_success_notification = SimpleHttpOperator(
        task_id='send_success_notification',
        http_conn_id='slack_webhook',
        endpoint='',
        method='POST',
        data=json.dumps({
            "text": "✅ Airflow DAG Success: ELT pipeline completed successfully!"
        }),
        headers={"Content-Type": "application/json"},
        response_check=lambda response: response.status_code == 200,
        trigger_rule='all_success',
    )

    send_failure_notification = SimpleHttpOperator(
        task_id='send_failure_notification',
        http_conn_id='slack_webhook',
        endpoint='',
        method='POST',
        data=json.dumps({
            "text": "❌ Airflow DAG Failure: ELT pipeline encountered an error!"
        }),
        headers={"Content-Type": "application/json"},
        trigger_rule='one_failed',
    )

    create_mau_summary >> validate_data >> [send_success_notification, send_failure_notification]