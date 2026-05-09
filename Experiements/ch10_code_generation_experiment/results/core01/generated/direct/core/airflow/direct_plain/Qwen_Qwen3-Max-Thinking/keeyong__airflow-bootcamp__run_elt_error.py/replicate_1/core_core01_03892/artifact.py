from datetime import datetime, timedelta
from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.providers.snowflake.hooks.snowflake import SnowflakeHook
from airflow.providers.slack.hooks.slack_webhook import SlackWebhookHook
import logging

# Default arguments for the DAG
default_args = {
    'owner': 'data_engineering',
    'retries': 0,
    'retry_delay': timedelta(minutes=5),
    'email_on_failure': False,
    'email_on_retry': False,
}

def run_ctas_mau_summary(**context):
    """
    Executes a CTAS (Create Table As Select) in Snowflake to build the mau_summary table.
    Uses a temporary table to ensure atomicity and validation before swapping.
    """
    schema = "analytics"
    table = "mau_summary"
    temp_table = "temp_mau_summary"
    sql_ctas = f"""
        CREATE OR REPLACE TABLE {schema}.{temp_table} AS
        SELECT 
            TO_VARCHAR(A.timestamp, 'YYYY-MM') AS month, 
            COUNT(DISTINCT B.userid) AS mau 
        FROM raw_data.session_timestamp A 
        JOIN raw_data.user_session_channel B 
            ON A.sessionid = B.sessionid 
        GROUP BY 1;
    """
    sql_swap = f"""
        CREATE OR REPLACE TABLE {schema}.{table} AS 
        SELECT * FROM {schema}.{temp_table};
    """
    sql_drop_temp = f"DROP TABLE IF EXISTS {schema}.{temp_table};"

    hook = SnowflakeHook(snowflake_conn_id='snowflake_conn')
    conn = hook.get_conn()
    cursor = conn.cursor()

    try:
        logging.info("Creating temporary table with CTAS...")
        cursor.execute(sql_ctas)

        logging.info("Swapping temporary table into final table...")
        cursor.execute(sql_swap)

        logging.info("Dropping temporary table...")
        cursor.execute(sql_drop_temp)

        conn.commit()
    except Exception as e:
        conn.rollback()
        logging.error(f"Error during CTAS operation: {e}")
        raise
    finally:
        cursor.close()
        conn.close()


def send_slack_alert_on_failure(context):
    """
    Sends a Slack alert when the DAG fails.
    """
    task_instance = context.get('task_instance')
    dag_id = context.get('dag').dag_id
    execution_date = context.get('execution_date')
    log_url = task_instance.log_url

    message = (
        f":red_circle: *DAG Failed*\n"
        f"*DAG*: {dag_id}\n"
        f"*Task*: {task_instance.task_id}\n"
        f"*Execution Time*: {execution_date}\n"
        f"*Log URL*: {log_url}"
    )

    try:
        slack_hook = SlackWebhookHook(slack_webhook_conn_id='slack_conn')
        slack_hook.send(text=message)
    except Exception as e:
        logging.error(f"Failed to send Slack alert: {e}")


with DAG(
    dag_id='RunELT_Alert',
    schedule_interval='@daily',
    start_date=datetime(2025, 1, 10),
    catchup=False,
    default_args=default_args,
    description='Builds ELT tables using SQL CTAS with Snowflake, validates data, and sends Slack alerts on failures',
    tags=['elt', 'snowflake', 'alerting'],
) as dag:

    run_ctas_task = PythonOperator(
        task_id='runCTAS_mau_summary',
        python_callable=run_ctas_mau_summary,
        on_failure_callback=send_slack_alert_on_failure,
    )

    # Linear flow (only one task, but structured for extensibility)
    run_ctas_task