from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.providers.snowflake.operators.snowflake import SnowflakeOperator
from airflow.providers.slack.operators.slack_webhook import SlackWebhookOperator
from airflow.utils.dates import days_ago
from datetime import datetime, timedelta

default_args = {
    'owner': 'airflow',
    'depends_on_past': False,
    'start_date': days_ago(1),
    'email_on_failure': False,
    'email_on_retry': False,
    'retries': 1,
    'retry_delay': timedelta(minutes=5),
}

def validate_mau_summary():
    # Placeholder for data validation logic
    # Return True if validation passes, False otherwise
    return True

with DAG(
    'RunELT_Alert',
    default_args=default_args,
    description='Builds ELT tables using SQL CTAS with Snowflake, validates data, and sends Slack alerts on failures',
    schedule_interval='@daily',
    catchup=False,
    start_date=datetime(2025, 1, 10),
) as dag:

    run_ctas_mau_summary = SnowflakeOperator(
        task_id='runCTAS_mau_summary',
        snowflake_conn_id='snowflake_conn',
        sql="""
            CREATE OR REPLACE TABLE analytics.mau_summary AS
            SELECT 
                TO_VARCHAR(A.timestamp, 'YYYY-MM') AS month, 
                COUNT(DISTINCT B.userid) AS mau 
            FROM raw_data.session_timestamp A 
            JOIN raw_data.user_session_channel B 
            ON A.sessionid = B.sessionid 
            GROUP BY 1;
        """,
    )

    validate_data = PythonOperator(
        task_id='validate_data',
        python_callable=validate_mau_summary,
    )

    send_success_alert = SlackWebhookOperator(
        task_id='send_success_alert',
        slack_webhook_conn_id='slack_webhook',
        message='ELT pipeline completed successfully for analytics.mau_summary',
    )

    send_failure_alert = SlackWebhookOperator(
        task_id='send_failure_alert',
        slack_webhook_conn_id='slack_webhook',
        message='ELT pipeline failed for analytics.mau_summary',
        trigger_rule='one_failed',
    )

    run_ctas_mau_summary >> validate_data >> [send_success_alert, send_failure_alert]