from datetime import datetime, timedelta
from airflow import DAG
from airflow.providers.snowflake.operators.snowflake import SnowflakeOperator
from airflow.providers.slack.operators.slack_webhook import SlackWebhookOperator
from airflow.operators.python import PythonOperator
from airflow.utils.trigger_rule import TriggerRule

default_args = {
    'owner': 'keeyong',
    'depends_on_past': False,
    'start_date': datetime(2025, 1, 10),
    'email_on_failure': False,
    'email_on_retry': False,
    'retries': 1,
    'retry_delay': timedelta(minutes=5),
    'snowflake_conn_id': 'snowflake_conn',
    'slack_webhook_conn_id': 'slack_webhook',
}

def validate_mau_summary(**context):
    """Validate the MAU summary table data"""
    from airflow.providers.snowflake.hooks.snowflake import SnowflakeHook
    hook = SnowflakeHook(snowflake_conn_id='snowflake_conn')
    
    # Check if table has data
    check_sql = """
    SELECT COUNT(*) as row_count 
    FROM analytics.mau_summary 
    WHERE month >= DATEADD(month, -1, CURRENT_DATE());
    """
    
    result = hook.get_first(check_sql)
    row_count = result[0] if result else 0
    
    if row_count == 0:
        raise ValueError(f"MAU summary table has no data for recent months. Found {row_count} rows.")
    
    # Check for reasonable MAU counts (should be > 0)
    validate_sql = """
    SELECT COUNT(*) as invalid_count 
    FROM analytics.mau_summary 
    WHERE mau <= 0 OR mau IS NULL;
    """
    
    result = hook.get_first(validate_sql)
    invalid_count = result[0] if result else 0
    
    if invalid_count > 0:
        raise ValueError(f"Found {invalid_count} rows with invalid MAU counts (<= 0 or NULL).")
    
    print(f"Validation passed: {row_count} rows found, 0 invalid MAU counts")

def send_failure_alert(context):
    """Send Slack notification on failure"""
    task_instance = context['task_instance']
    dag_id = task_instance.dag_id
    task_id = task_instance.task_id
    error_message = task_instance.xcom_pull(task_ids=task_id, key='return_value')
    
    SlackWebhookOperator(
        task_id='send_failure_alert',
        slack_webhook_conn_id='slack_webhook',
        message=f"""
        :x: DAG {dag_id} FAILED
        Task: {task_id}
        Error: {error_message}
        Execution Date: {context['execution_date']}
        """,
        username='Airflow',
    ).execute(context)

with DAG(
    dag_id='keeyong__airflow-bootcamp__run_elt_error',
    dag_display_name='RunELT_Alert',
    default_args=default_args,
    schedule_interval='@daily',
    catchup=False,
    tags=['elt', 'analytics', 'mau'],
    description='Builds ELT tables using SQL CTAS with Snowflake, validates data, and sends Slack alerts on failures',
) as dag:
    
    create_mau_summary = SnowflakeOperator(
        task_id='runCTAS_mau_summary',
        sql="""
        CREATE OR REPLACE TABLE analytics.mau_summary AS
        SELECT 
            TO_VARCHAR(A.timestamp, 'YYYY-MM') AS month, 
            COUNT(DISTINCT B.userid) AS mau 
        FROM raw_data.session_timestamp A 
        JOIN raw_data.user_session_channel B ON A.sessionid = B.sessionid 
        GROUP BY 1;
        """,
        snowflake_conn_id='snowflake_conn',
        warehouse='COMPUTE_WH',
        database='ANALYTICS_DB',
        schema='ANALYTICS',
    )
    
    validate_mau_data = PythonOperator(
        task_id='validate_mau_summary',
        python_callable=validate_mau_summary,
    )
    
    success_notification = SlackWebhookOperator(
        task_id='send_success_notification',
        slack_webhook_conn_id='slack_webhook',
        message="""
        :white_check_mark: ELT Pipeline Completed Successfully
        DAG: keeyong__airflow-bootcamp__run_elt_error
        MAU summary table updated and validated
        Execution Date: {{ ds }}
        """,
        username='Airflow',
        trigger_rule=TriggerRule.ALL_SUCCESS,
    )
    
    failure_notification = PythonOperator(
        task_id='send_failure_notification',
        python_callable=send_failure_alert,
        trigger_rule=TriggerRule.ONE_FAILED,
    )
    
    # Define task dependencies
    create_mau_summary >> validate_mau_data >> [success_notification, failure_notification]