from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.operators.email import EmailOperator
from airflow.providers.snowflake.operators.snowflake import SnowflakeOperator
from airflow.providers.snowflake.hooks.snowflake import SnowflakeHook
from airflow.utils.dates import days_ago
import logging
from datetime import datetime

default_args = {
    'owner': 'airflow',
    'start_date': days_ago(1),
    'retries': 1,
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

with DAG(
    'RunELT_Alert',
    default_args=default_args,
    description='Builds ELT tables using SQL CTAS with Snowflake',
    schedule_interval='@daily',
    catchup=False,
    start_date=datetime(2025, 1, 10),
) as dag:

    run_ctas = PythonOperator(
        task_id='runCTAS_mau_summary',
        python_callable=run_ctas_mau_summary,
    )

    run_ctas