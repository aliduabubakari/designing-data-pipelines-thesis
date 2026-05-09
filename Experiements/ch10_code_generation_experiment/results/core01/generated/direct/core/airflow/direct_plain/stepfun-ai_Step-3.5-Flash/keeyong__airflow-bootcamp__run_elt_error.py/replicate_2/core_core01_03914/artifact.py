from airflow import DAG
from airflow.providers.snowflake.operators.snowflake import SnowflakeOperator
from airflow.providers.slack.operators.slack_webhook import SlackWebhookOperator
from airflow.utils.trigger_rule import TriggerRule
from datetime import datetime, timedelta

default_args = {
    'owner': 'airflow',
    'depends_on_past': False,
    'email_on_failure': False,
    'email_on_retry': False,
    'retries': 0,
    'retry_delay': timedelta(minutes=5),
}

with DAG(
    'keeyong__airflow-bootcamp__run_elt_error',
    schedule_interval='@daily',
    start_date=datetime(2025, 1, 10),
    catchup=False,
    default_args=default_args,
    tags=['elt', 'snowflake', 'slack'],
) as dag:

    runCTAS_mau_summary = SnowflakeOperator(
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

    send_slack_alert = SlackWebhookOperator(
        task_id='send_slack_alert',
        slack_webhook_conn_id='slack_default',
        message='ELT pipeline failed: runCTAS_mau_summary task did not complete successfully',
        trigger_rule=TriggerRule.ONE_FAILED,
    )

    runCTAS_mau_summary >> send_slack_alert