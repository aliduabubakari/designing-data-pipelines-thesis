from datetime import datetime, timedelta
from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.providers.snowflake.operators.snowflake import SnowflakeOperator
from airflow.providers.slack.operators.slack import SlackAPIPostOperator
from airflow.utils.trigger_rule import TriggerRule
from airflow.exceptions import AirflowException

default_args = {
    'owner': 'airflow',
    'depends_on_past': False,
    'start_date': datetime(2025, 1, 10),
    'email_on_failure': False,
    'email_on_retry': False,
    'retries': 1,
    'retry_delay': timedelta(minutes=5),
}

dag = DAG(
    'keeyong__airflow-bootcamp__run_elt_error',
    default_args=default_args,
    description='RunELT_Alert: Builds ELT tables using SQL CTAS with Snowflake, validates data, and sends Slack alerts on failures',
    schedule_interval='@daily',
    catchup=False,
    tags=['elt', 'snowflake', 'analytics'],
)

def run_ctas_mau_summary():
    from airflow.providers.snowflake.hooks.snowflake import SnowflakeHook
    import logging
    
    hook = SnowflakeHook(snowflake_conn_id='snowflake_conn')
    
    ctas_sql = """
    CREATE OR REPLACE TABLE analytics.temp_mau_summary AS
    SELECT TO_VARCHAR(A.timestamp, 'YYYY-MM') AS month, 
           COUNT(DISTINCT B.userid) AS mau 
    FROM raw_data.session_timestamp A 
    JOIN raw_data.user_session_channel B ON A.sessionid = B.sessionid 
    GROUP BY 1;
    """
    
    try:
        hook.run(ctas_sql)
        logging.info("CTAS operation completed successfully")
    except Exception as e:
        logging.error(f"CTAS operation failed: {str(e)}")
        raise AirflowException(f"CTAS operation failed: {str(e)}")

def validate_mau_summary():
    from airflow.providers.snowflake.hooks.snowflake import SnowflakeHook
    import logging
    
    hook = SnowflakeHook(snowflake_conn_id='snowflake_conn')
    
    validation_sql = """
    SELECT COUNT(*) as record_count,
           COUNT(DISTINCT month) as month_count,
           MIN(mau) as min_mau,
           MAX(mau) as max_mau
    FROM analytics.temp_mau_summary;
    """
    
    try:
        result = hook.get_first(validation_sql)
        record_count, month_count, min_mau, max_mau = result
        
        if record_count == 0:
            raise AirflowException("No records found in temp_mau_summary table")
        
        if month_count == 0:
            raise AirflowException("No distinct months found in temp_mau_summary table")
        
        if min_mau is None or min_mau <= 0:
            raise AirflowException(f"Invalid MAU values detected. Min MAU: {min_mau}")
        
        logging.info(f"Validation passed - Records: {record_count}, Months: {month_count}, Min MAU: {min_mau}, Max MAU: {max_mau}")
        
    except Exception as e:
        logging.error(f"Validation failed: {str(e)}")
        raise AirflowException(f"Validation failed: {str(e)}")

def promote_temp_table():
    from airflow.providers.snowflake.hooks.snowflake import SnowflakeHook
    import logging
    
    hook = SnowflakeHook(snowflake_conn_id='snowflake_conn')
    
    promote_sql = """
    CREATE OR REPLACE TABLE analytics.mau_summary AS
    SELECT * FROM analytics.temp_mau_summary;
    """
    
    try:
        hook.run(promote_sql)
        logging.info("Temp table promoted to production successfully")
    except Exception as e:
        logging.error(f"Table promotion failed: {str(e)}")
        raise AirflowException(f"Table promotion failed: {str(e)}")

def send_failure_notification(context):
    from airflow.providers.slack.operators.slack import SlackAPIPostOperator
    import logging
    
    task_instance = context['task_instance']
    dag_id = context['dag'].dag_id
    execution_date = context['execution_date']
    error_message = task_instance.xcom_pull(task_ids=task_instance.task_id, key='return_value')
    
    SlackAPIPostOperator(
        task_id='slack_failure_notification',
        slack_conn_id='slack_conn',
        channel='#data-alerts',
        text=f"""
        :x: DAG Failure Alert
        
        *DAG*: {dag_id}
        *Execution Date*: {execution_date}
        *Failed Task*: {task_instance.task_id}
        *Error*: {error_message}
        
        Please investigate the issue immediately.
        """,
        username='Airflow Bot'
    ).execute(context)

run_ctas = PythonOperator(
    task_id='runCTAS_mau_summary',
    python_callable=run_ctas_mau_summary,
    dag=dag,
)

validate_data = PythonOperator(
    task_id='validate_mau_summary',
    python_callable=validate_mau_summary,
    dag=dag,
)

promote_table = PythonOperator(
    task_id='promote_mau_summary',
    python_callable=promote_temp_table,
    dag=dag,
)

send_success_notification = SlackAPIPostOperator(
    task_id='send_success_notification',
    slack_conn_id='slack_conn',
    channel='#data-alerts',
    text="""
    :white_check_mark: ELT Pipeline Success
    
    *DAG*: keeyong__airflow-bootcamp__run_elt_error
    *Status*: Completed successfully
    *Table*: analytics.mau_summary updated
    
    Monthly Active Users summary has been refreshed.
    """,
    username='Airflow Bot',
    trigger_rule=TriggerRule.ALL_SUCCESS,
    dag=dag,
)

send_failure_alert = PythonOperator(
    task_id='send_failure_alert',
    python_callable=send_failure_notification,
    trigger_rule=TriggerRule.ONE_FAILED,
    dag=dag,
)

run_ctas >> validate_data >> promote_table >> send_success_notification
[run_ctas, validate_data, promote_table] >> send_failure_alert