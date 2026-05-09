from datetime import datetime, timedelta
from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.operators.branch import BranchPythonOperator
from airflow.operators.email import EmailOperator
from airflow.utils.task_group import TaskGroup

# Default arguments for the DAG
default_args = {
    'owner': 'data_quality_team',
    'retries': 1,
    'retry_delay': timedelta(minutes=5),
    'email_on_failure': False,
    'email_on_retry': False,
}

def ingest_csv_callable(**context):
    # Simulate CSV ingestion
    file_path = "/data/raw/customers_20240101.csv"
    # In real use, read file and push to XCom or store in temp location
    context['ti'].xcom_push(key='ingest_data', value={'file': file_path, 'records': 1000})
    return 'ingest_complete'

def quality_check_callable(**context):
    # Simulate quality scoring and decision
    ingest_data = context['ti'].xcom_pull(task_ids='ingest_csv', key='ingest_data')
    # Dummy logic: assume quality score >= 0.8 is good
    quality_score = 0.85  # placeholder
    if quality_score >= 0.8:
        decision = 'production_load'
    else:
        decision = 'quarantine_and_alert'
    context['ti'].xcom_push(key='quality_decision', value=decision)
    return decision

def production_load_callable(**context):
    ingest_data = context['ti'].xcom_pull(task_ids='ingest_csv', key='ingest_data')
    # Simulate loading to production
    context['ti'].xcom_push(key='production_load_status', value='success')
    return 'production_loaded'

def quarantine_and_alert_callable(**context):
    ingest_data = context['ti'].xcom_pull(task_ids='ingest_csv', key='ingest_data')
    # Simulate moving to quarantine
    context['ti'].xcom_push(key='quarantine_status', value='quarantined')
    return 'quarantined'

def cleanup_callable(**context):
    # Cleanup logic: could remove temp files, etc.
    context['ti'].xcom_push(key='cleanup_status', value='cleaned')
    return 'cleanup_done'

with DAG(
    dag_id='data_quality_gate',
    schedule_interval='@daily',
    start_date=datetime(2024, 1, 1),
    catchup=False,
    default_args=default_args,
    tags=['data_quality', 'branch_merge'],
) as dag:

    ingest_csv = PythonOperator(
        task_id='ingest_csv',
        python_callable=ingest_csv_callable,
    )

    quality_check = BranchPythonOperator(
        task_id='quality_check',
        python_callable=quality_check_callable,
    )

    production_load = PythonOperator(
        task_id='production_load',
        python_callable=production_load_callable,
    )

    quarantine_and_alert = PythonOperator(
        task_id='quarantine_and_alert',
        python_callable=quarantine_and_alert_callable,
    )

    send_alert_email = EmailOperator(
        task_id='send_alert_email',
        to='data-stewards@company.com',
        subject='Data Quality Alert - Customer Data',
        html_content='The customer data batch has been quarantined due to quality issues.',
    )

    cleanup = PythonOperator(
        task_id='cleanup',
        python_callable=cleanup_callable,
        trigger_rule='none_failed_min_one_success',  # ensures cleanup runs after either branch
    )

    # Set dependencies
    ingest_csv >> quality_check
    quality_check >> [production_load, quarantine_and_alert]
    production_load >> cleanup
    quarantine_and_alert >> send_alert_email >> cleanup