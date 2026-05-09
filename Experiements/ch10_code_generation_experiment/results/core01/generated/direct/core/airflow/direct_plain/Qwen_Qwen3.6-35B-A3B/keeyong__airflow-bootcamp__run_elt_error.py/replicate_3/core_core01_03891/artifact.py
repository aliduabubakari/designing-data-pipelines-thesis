from datetime import datetime, timedelta
from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.hooks.base import BaseHook
import snowflake.connector
import requests
import logging
import os

logger = logging.getLogger(__name__)


def run_ctas_mau_summary(**context):
    """
    Executes CTAS to build analytics.mau_summary and validates row count.
    Mechanism: python_callable
    """
    logger.info("Starting CTAS for analytics.mau_summary")
    try:
        conn = BaseHook.get_connection('snowflake_conn')
        sf_conn = snowflake.connector.connect(
            user=conn.login,
            password=conn.password,
            account=conn.host,
            database=conn.extra_dejson.get('database', 'ANALYTICS'),
            schema='ANALYTICS'
        )
        cursor = sf_conn.cursor()

        sql = """
        CREATE OR REPLACE TABLE analytics.mau_summary AS
        SELECT TO_VARCHAR(A.timestamp, 'YYYY-MM') AS month, COUNT(DISTINCT B.userid) AS mau
        FROM raw_data.session_timestamp A
        JOIN raw_data.user_session_channel B ON A.sessionid = B.sessionid
        GROUP BY 1;
        """
        cursor.execute(sql)
        sf_conn.commit()

        # Data Validation
        cursor.execute("SELECT COUNT(*) FROM analytics.mau_summary")
        row_count = cursor.fetchone()[0]
        if row_count == 0:
            raise ValueError("Data validation failed: analytics.mau_summary contains no rows.")
        logger.info(f"Data validation passed: {row_count} rows in analytics.mau_summary")

        cursor.close()
        sf_conn.close()
        logger.info("CTAS and validation completed successfully.")
    except Exception as e:
        logger.error(f"CTAS or validation failed: {str(e)}")
        raise e


def send_slack_alert(context):
    """
    Sends a Slack notification on task failure.
    Mechanism: http_request / notification
    """
    slack_webhook_url = os.getenv("SLACK_WEBHOOK_URL", "https://hooks.slack.com/services/T00000000/B00000000/XXXXXXXXXXXXXXXXXXXXXXXX")
    payload = {
        "text": f"🚨 Airflow Alert: Task `{context['task_instance'].task_id}` in DAG `{context['dag'].dag_id}` failed on execution date {context['execution_date']}."
    }
    try:
        requests.post(slack_webhook_url, json=payload, timeout=10)
        logger.info("Slack alert sent successfully.")
    except Exception as e:
        logger.error(f"Failed to send Slack alert: {str(e)}")


with DAG(
    dag_id='keeyong__airflow-bootcamp__run_elt_error',
    schedule_interval='@daily',
    start_date=datetime(2025, 1, 10),
    catchup=False,
    default_args={
        'owner': 'airflow',
        'retries': 1,
        'retry_delay': timedelta(minutes=5),
        'email_on_failure': False,
    },
    tags=['elt', 'snowflake', 'slack'],
    description='Builds ELT tables using SQL CTAS with Snowflake, validates data, and sends Slack alerts on failures',
) as dag:

    run_ctas_task = PythonOperator(
        task_id='runCTAS_mau_summary',
        python_callable=run_ctas_mau_summary,
        on_failure_callback=send_slack_alert,
    )