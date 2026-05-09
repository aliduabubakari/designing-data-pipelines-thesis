from __future__ import annotations

import pendulum
from airflow.models.dag import DAG
from airflow.operators.python import PythonOperator
from airflow.providers.snowflake.operators.snowflake import SnowflakeOperator
from airflow.providers.slack.operators.slack import SlackAPIPostOperator
from airflow.providers.slack.notifications.slack import send_slack_notification
from airflow.exceptions import AirflowException


def validate_mau_summary(**context):
    """Validate the MAU summary table data quality."""
    from airflow.providers.snowflake.hooks.snowflake import SnowflakeHook
    
    snowflake_hook = SnowflakeHook(snowflake_conn_id="snowflake_conn")
    
    # Check if table has data
    check_sql = "SELECT COUNT(*) FROM analytics.mau_summary"
    result = snowflake_hook.get_first(check_sql)
    
    if result[0] == 0:
        raise AirflowException("MAU summary table is empty!")
    
    # Check for data quality - ensure we have reasonable MAU counts
    quality_sql = """
    SELECT COUNT(*) FROM analytics.mau_summary 
    WHERE mau < 0 OR month IS NULL
    """
    bad_records = snowflake_hook.get_first(quality_sql)[0]
    
    if bad_records > 0:
        raise AirflowException(f"Found {bad_records} bad records in MAU summary table!")
    
    return f"Validation passed. Found {result[0]} records in MAU summary table."


def send_failure_slack(context):
    """Send Slack notification on task failure."""
    slack_msg = f"""
    :red_circle: Task Failed
    *DAG*: {context['dag'].dag_id}
    *Task*: {context['task_instance'].task_id}
    *Execution Time*: {context['execution_date']}
    *Log URL*: {context['task_instance'].log_url}
    """
    
    SlackAPIPostOperator(
        task_id="slack_failure_notification",
        slack_conn_id="slack_conn",
        text=slack_msg,
        channel="#data-alerts"
    ).execute(context)


with DAG(
    dag_id="keeyong__airflow-bootcamp__run_elt_error",
    dag_display_name="RunELT_Alert",
    start_date=pendulum.datetime(2025, 1, 10, tz="UTC"),
    schedule_interval="@daily",
    catchup=False,
    default_args={
        "retries": 1,
        "retry_delay": pendulum.duration(minutes=5),
        "on_failure_callback": send_failure_slack,
    },
    tags=["elt", "snowflake", "analytics"],
    description="Builds ELT tables using SQL CTAS with Snowflake, validates data, and sends Slack alerts on failures",
) as dag:
    
    # Step 1: Run CTAS to create/update MAU summary table
    run_ctas_mau_summary = SnowflakeOperator(
        task_id="runCTAS_mau_summary",
        snowflake_conn_id="snowflake_conn",
        sql="""
        CREATE OR REPLACE TABLE analytics.mau_summary AS
        SELECT 
            TO_VARCHAR(A.timestamp, 'YYYY-MM') AS month, 
            COUNT(DISTINCT B.userid) AS mau 
        FROM raw_data.session_timestamp A 
        JOIN raw_data.user_session_channel B ON A.sessionid = B.sessionid 
        GROUP BY 1
        """,
        warehouse="COMPUTE_WH",
        database="ANALYTICS_DB",
        schema="ANALYTICS",
    )
    
    # Step 2: Validate the created table
    validate_mau = PythonOperator(
        task_id="validate_mau_summary",
        python_callable=validate_mau_summary,
    )
    
    # Step 3: Send success notification to Slack
    send_success_notification = SlackAPIPostOperator(
        task_id="send_success_notification",
        slack_conn_id="slack_conn",
        text="""
        :large_green_circle: ELT Pipeline Completed Successfully
        *DAG*: keeyong__airflow-bootcamp__run_elt_error
        *Table*: analytics.mau_summary updated successfully
        """,
        channel="#data-alerts",
    )
    
    # Define task dependencies (linear flow)
    run_ctas_mau_summary >> validate_mau >> send_success_notification