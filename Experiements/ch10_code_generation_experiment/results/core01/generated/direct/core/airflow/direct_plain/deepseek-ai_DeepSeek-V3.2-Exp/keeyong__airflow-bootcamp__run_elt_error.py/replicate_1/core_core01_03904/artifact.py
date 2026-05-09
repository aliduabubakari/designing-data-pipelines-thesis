import pendulum
from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.operators.email import EmailOperator
from airflow.providers.slack.operators.slack_webhook import SlackWebhookOperator
from airflow.providers.snowflake.operators.snowflake import SnowflakeOperator
from airflow.providers.snowflake.hooks.snowflake import SnowflakeHook
from airflow.utils.trigger_rule import TriggerRule

default_args = {
    'owner': 'airflow',
    'depends_on_past': False,
    'start_date': pendulum.datetime(2025, 1, 10, tz="UTC"),
    'email_on_failure': False,
    'email_on_retry': False,
    'retries': 1,
}

def run_ctas_mau_summary():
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
        cursor.execute("SELECT COUNT(*) FROM analytics.mau_summary")
        result = cursor.fetchone()
        if result[0] == 0:
            raise ValueError("CTAS operation resulted in empty table.")
    finally:
        cursor.close()
        connection.close()

def validate_mau_summary():
    sql = """
    SELECT
        COUNT(*) AS row_count,
        COUNT(DISTINCT month) AS unique_months,
        SUM(CASE WHEN mau IS NULL THEN 1 ELSE 0 END) AS null_mau_count
    FROM analytics.mau_summary;
    """
    hook = SnowflakeHook(snowflake_conn_id='snowflake_conn')
    connection = hook.get_conn()
    cursor = connection.cursor()
    try:
        cursor.execute(sql)
        result = cursor.fetchone()
        row_count, unique_months, null_mau_count = result
        if row_count == 0:
            raise ValueError("Validation failed: Table is empty.")
        if null_mau_count > 0:
            raise ValueError(f"Validation failed: Found {null_mau_count} rows with NULL mau.")
    finally:
        cursor.close()
        connection.close()

with DAG(
    dag_id='keeyong__airflow-bootcamp__run_elt_error.py',
    default_args=default_args,
    description='Builds ELT tables using SQL CTAS with Snowflake, validates data, and sends Slack alerts on failures',
    schedule_interval='@daily',
    catchup=False,
    tags=['elt', 'snowflake', 'slack'],
) as dag:

    run_ctas_task = PythonOperator(
        task_id='runCTAS_mau_summary',
        python_callable=run_ctas_mau_summary,
    )

    validate_data_task = PythonOperator(
        task_id='validate_mau_summary',
        python_callable=validate_mau_summary,
    )

    success_notification = SlackWebhookOperator(
        task_id='success_slack_alert',
        slack_webhook_conn_id='slack_webhook',
        message='ELT pipeline RunELT_Alert completed successfully.',
        trigger_rule=TriggerRule.ALL_SUCCESS,
    )

    failure_notification = SlackWebhookOperator(
        task_id='failure_slack_alert',
        slack_webhook_conn_id='slack_webhook',
        message='ELT pipeline RunELT_Alert failed. Check Airflow logs for details.',
        trigger_rule=TriggerRule.ONE_FAILED,
    )

    run_ctas_task >> validate_data_task >> [success_notification, failure_notification]