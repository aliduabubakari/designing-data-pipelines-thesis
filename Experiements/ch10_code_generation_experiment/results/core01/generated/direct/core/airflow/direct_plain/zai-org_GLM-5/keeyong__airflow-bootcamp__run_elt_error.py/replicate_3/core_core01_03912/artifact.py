"""
RunELT_Alert DAG
Builds ELT tables using SQL CTAS with Snowflake, validates data, and sends Slack alerts on failures.
"""

from datetime import datetime, timedelta

from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.providers.snowflake.hooks.snowflake import SnowflakeHook
from airflow.providers.slack.operators.slack_webhook import SlackWebhookOperator
from airflow.utils.trigger_rule import TriggerRule

default_args = {
    'owner': 'airflow',
    'depends_on_past': False,
    'email_on_failure': False,
    'email_on_retry': False,
    'retries': 1,
    'retry_delay': timedelta(minutes=5),
}


def run_ctas_mau_summary(**context):
    """
    Execute CTAS query to create or replace analytics.mau_summary table.
    Joins session_timestamp and user_session_channel tables to compute MAU.
    """
    snowflake_hook = SnowflakeHook(snowflake_conn_id='snowflake_conn')

    ctas_sql = """
        CREATE OR REPLACE TABLE analytics.mau_summary AS
        SELECT
            TO_VARCHAR(A.timestamp, 'YYYY-MM') AS month,
            COUNT(DISTINCT B.userid) AS mau
        FROM raw_data.session_timestamp A
        JOIN raw_data.user_session_channel B
            ON A.sessionid = B.sessionid
        GROUP BY 1;
    """

    snowflake_hook.run(ctas_sql)
    print("CTAS query executed successfully for analytics.mau_summary")
    return "CTAS completed"


def validate_mau_summary(**context):
    """
    Validate the mau_summary table has data after CTAS operation.
    Raises an exception if the table is empty.
    """
    snowflake_hook = SnowflakeHook(snowflake_conn_id='snowflake_conn')

    validation_sql = "SELECT COUNT(*) FROM analytics.mau_summary;"
    result = snowflake_hook.get_first(validation_sql)
    row_count = result[0] if result else 0

    if row_count == 0:
        raise ValueError("Validation failed: analytics.mau_summary table is empty")

    print(f"Validation passed: {row_count} rows in analytics.mau_summary")
    return f"Validation passed: {row_count} rows"


with DAG(
    dag_id='run_elt_alert',
    default_args=default_args,
    description='Builds ELT tables using SQL CTAS with Snowflake, validates data, and sends Slack alerts on failures',
    schedule_interval='@daily',
    start_date=datetime(2025, 1, 10),
    catchup=False,
    tags=['elt', 'snowflake', 'analytics', 'mau'],
) as dag:

    run_ctas = PythonOperator(
        task_id='run_ctas_mau_summary',
        python_callable=run_ctas_mau_summary,
    )

    validate_data = PythonOperator(
        task_id='validate_mau_summary',
        python_callable=validate_mau_summary,
    )

    slack_failure_notification = SlackWebhookOperator(
        task_id='slack_failure_notification',
        http_conn_id='slack_webhook',
        message=(
            ':red_circle: ELT Pipeline Failed!\n'
            '*DAG*: run_elt_alert\n'
            '*Execution Date*: {{ ds }}\n'
            'Check Airflow logs for details.'
        ),
        trigger_rule=TriggerRule.ONE_FAILED,
    )

    run_ctas >> validate_data
    [run_ctas, validate_data] >> slack_failure_notification