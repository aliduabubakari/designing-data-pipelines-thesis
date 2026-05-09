import pendulum
from airflow import DAG
from airflow.operators.python import PythonOperator, BranchPythonOperator
from airflow.providers.snowflake.operators.snowflake import SnowflakeOperator
from airflow.providers.snowflake.hooks.snowflake import SnowflakeHook
from airflow.providers.http.operators.http import SimpleHttpOperator
from airflow.providers.http.sensors.http import HttpSensor
from airflow.utils.trigger_rule import TriggerRule
import json

default_args = {
    'owner': 'airflow',
    'depends_on_past': False,
    'start_date': pendulum.datetime(2025, 1, 10, tz="UTC"),
    'email_on_failure': False,
    'email_on_retry': False,
    'retries': 1,
}

def run_ctas_mau_summary():
    """
    Create or replace analytics.mau_summary using CTAS with validation.
    """
    sql = """
    CREATE OR REPLACE TABLE analytics.mau_summary AS
    SELECT 
        TO_VARCHAR(A.timestamp, 'YYYY-MM') AS month,
        COUNT(DISTINCT B.userid) AS mau
    FROM 
        raw_data.session_timestamp A
    JOIN 
        raw_data.user_session_channel B ON A.sessionid = B.sessionid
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
    Validate the created table by checking row count and null values.
    """
    validation_sql = """
    SELECT 
        COUNT(*) as total_rows,
        SUM(CASE WHEN month IS NULL THEN 1 ELSE 0 END) as null_months,
        SUM(CASE WHEN mau IS NULL THEN 1 ELSE 0 END) as null_mau
    FROM analytics.mau_summary;
    """
    hook = SnowflakeHook(snowflake_conn_id='snowflake_conn')
    connection = hook.get_conn()
    cursor = connection.cursor()
    try:
        cursor.execute(validation_sql)
        result = cursor.fetchone()
        total_rows, null_months, null_mau = result
        if total_rows == 0:
            raise ValueError("Table analytics.mau_summary is empty.")
        if null_months > 0 or null_mau > 0:
            raise ValueError(f"Table contains null values: null_months={null_months}, null_mau={null_mau}")
        print(f"Validation passed: total_rows={total_rows}, null_months={null_months}, null_mau={null_mau}")
    finally:
        cursor.close()
        connection.close()

def branch_on_validation(**context):
    """
    Branch based on validation result.
    """
    ti = context['ti']
    try:
        ti.xcom_pull(task_ids='validate_mau_summary_task')
        return 'send_success_notification_task'
    except Exception:
        return 'send_failure_notification_task'

def send_slack_message(message, success=True):
    """
    Send a Slack notification via HTTP request.
    """
    import requests
    from airflow.models import Variable
    
    slack_webhook_url = Variable.get("slack_webhook_url", default_var=None)
    if not slack_webhook_url:
        raise ValueError("Slack webhook URL not configured in Airflow Variables.")
    
    color = "good" if success else "danger"
    payload = {
        "attachments": [
            {
                "color": color,
                "text": message,
                "fields": [
                    {
                        "title": "Pipeline",
                        "value": "RunELT_Alert",
                        "short": True
                    },
                    {
                        "title": "Status",
                        "value": "SUCCESS" if success else "FAILURE",
                        "short": True
                    }
                ]
            }
        ]
    }
    response = requests.post(
        slack_webhook_url,
        data=json.dumps(payload),
        headers={'Content-Type': 'application/json'}
    )
    response.raise_for_status()

def send_success_notification(**context):
    send_slack_message("ELT pipeline completed successfully for analytics.mau_summary.", success=True)

def send_failure_notification(**context):
    send_slack_message("ELT pipeline failed during validation for analytics.mau_summary.", success=False)

with DAG(
    dag_id='keeyong__airflow-bootcamp__run_elt_error',
    default_args=default_args,
    description='Builds ELT tables using SQL CTAS with Snowflake, validates data, and sends Slack alerts on failures',
    schedule_interval='@daily',
    catchup=False,
    tags=['elt', 'snowflake', 'slack'],
) as dag:

    run_ctas_task = PythonOperator(
        task_id='run_ctas_mau_summary_task',
        python_callable=run_ctas_mau_summary,
    )

    validate_task = PythonOperator(
        task_id='validate_mau_summary_task',
        python_callable=validate_mau_summary,
    )

    branch_task = BranchPythonOperator(
        task_id='branch_on_validation_task',
        python_callable=branch_on_validation,
        provide_context=True,
    )

    success_notification_task = PythonOperator(
        task_id='send_success_notification_task',
        python_callable=send_success_notification,
        trigger_rule=TriggerRule.NONE_FAILED_MIN_ONE_SUCCESS,
    )

    failure_notification_task = PythonOperator(
        task_id='send_failure_notification_task',
        python_callable=send_failure_notification,
        trigger_rule=TriggerRule.ALL_DONE,
    )

    run_ctas_task >> validate_task >> branch_task
    branch_task >> success_notification_task
    branch_task >> failure_notification_task