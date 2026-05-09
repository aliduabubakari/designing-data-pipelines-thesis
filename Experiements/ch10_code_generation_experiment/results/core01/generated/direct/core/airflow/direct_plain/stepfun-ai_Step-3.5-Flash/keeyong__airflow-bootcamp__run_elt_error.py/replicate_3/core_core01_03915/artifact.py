from datetime import datetime, timedelta
import json

from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.operators.http import SimpleHttpOperator
from airflow.providers.snowflake.hooks.snowflake import SnowflakeHook
from airflow.utils.trigger_rule import TriggerRule

default_args = {
    'owner': 'airflow',
    'depends_on_past': False,
    'retries': 1,
    'retry_delay': timedelta(minutes=5),
}

def run_ctas_mau_summary():
    hook = SnowflakeHook(snowflake_conn_id='snowflake_conn')
    sql = """
        CREATE OR REPLACE TABLE analytics.mau_summary AS
        SELECT TO_VARCHAR(A.timestamp, 'YYYY-MM') AS month, 
               COUNT(DISTINCT B.userid) AS mau 
        FROM raw_data.session_timestamp A 
        JOIN raw_data.user_session_channel B 
          ON A.sessionid = B.sessionid 
        GROUP BY 1
    """
    hook.run(sql)

def validate_mau_summary():
    hook = SnowflakeHook(snowflake_conn_id='snowflake_conn')
    result = hook.get_first("SELECT COUNT(*) FROM analytics.mau_summary")
    count = result[0] if result else 0
    if count == 0:
        raise ValueError("Validation failed: analytics.mau_summary is empty")

with DAG(
    'keeyong__airflow-bootcamp__run_elt_error',
    schedule_interval='@daily',
    start_date=datetime(2025, 1, 10),
    catchup=False,
    default_args=default_args,
    tags=['elt', 'snowflake'],
) as dag:

    run_ctas = PythonOperator(
        task_id='runCTAS_mau_summary',
        python_callable=run_ctas_mau_summary,
    )

    validate = PythonOperator(
        task_id='validate_mau_summary',
        python_callable=validate_mau_summary,
    )

    send_slack_alert = SimpleHttpOperator(
        task_id='send_slack_alert',
        http_conn_id='slack_webhook',
        endpoint='',
        method='POST',
        data=json.dumps({
            'text': 'ELT DAG failed. Check logs for details.',
            'channel': '#alerts'
        }),
        headers={'Content-Type': 'application/json'},
        trigger_rule=TriggerRule.ONE_FAILED,
    )

    run_ctas >> validate >> send_slack_alert