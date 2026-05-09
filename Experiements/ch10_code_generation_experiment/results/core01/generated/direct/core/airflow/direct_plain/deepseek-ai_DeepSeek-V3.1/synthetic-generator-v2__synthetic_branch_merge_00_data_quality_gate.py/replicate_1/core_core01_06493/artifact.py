import json
from datetime import datetime, timedelta
from airflow import DAG
from airflow.operators.python import PythonOperator, BranchPythonOperator
from airflow.operators.email import EmailOperator
from airflow.utils.email import send_email

default_args = {
    'owner': 'airflow',
    'depends_on_past': False,
    'start_date': datetime(2024, 1, 1),
    'retries': 1,
    'retry_delay': timedelta(minutes=5),
    'email_on_failure': False,
    'email_on_retry': False,
}

def ingest_csv(**kwargs):
    # Placeholder for CSV ingestion logic
    # Input: /data/raw/customers_20240101.csv
    # Output: ingest_data (simulated as a string for example)
    file_path = "/data/raw/customers_20240101.csv"
    try:
        with open(file_path, 'r') as file:
            data = file.read()
        kwargs['ti'].xcom_push(key='ingest_data', value=data)
        return "CSV ingested successfully"
    except Exception as e:
        raise Exception(f"Failed to ingest CSV: {str(e)}")

def quality_check(**kwargs):
    # Placeholder for quality check logic
    # Input: ingest_data from XCom
    # Output: routing decision ('production_load' or 'quarantine_and_alert')
    ti = kwargs['ti']
    data = ti.xcom_pull(task_ids='ingest_csv', key='ingest_data')
    # Example quality check: if data contains 'error', route to quarantine
    if data and 'error' in data:
        decision = 'quarantine_and_alert'
    else:
        decision = 'production_load'
    ti.xcom_push(key='quality_decision', value=decision)
    return decision

def production_load(**kwargs):
    # Placeholder for production load logic
    # Input: ingest_data from XCom
    # Output: production_load_status
    ti = kwargs['ti']
    data = ti.xcom_pull(task_ids='ingest_csv', key='ingest_data')
    # Simulate loading to production
    print(f"Loading to production: {len(data)} characters")
    return "Production load completed"

def quarantine_and_alert(**kwargs):
    # Placeholder for quarantine logic
    # Input: ingest_data from XCom
    # Output: quarantine_status
    ti = kwargs['ti']
    data = ti.xcom_pull(task_ids='ingest_csv', key='ingest_data')
    # Simulate moving to quarantine
    print(f"Moving to quarantine: {len(data)} characters")
    return "Quarantine completed"

def cleanup(**kwargs):
    # Placeholder for cleanup logic
    # Input: production_load_status and quality_alert_confirmation from XCom (if available)
    # Output: cleanup_status
    print("Cleaning up temporary resources")
    return "Cleanup completed"

with DAG(
    'data_quality_gate',
    default_args=default_args,
    description='Data Quality Gate Pipeline',
    schedule_interval='@daily',
    catchup=False,
    tags=['data_quality'],
) as dag:

    ingest_csv_task = PythonOperator(
        task_id='ingest_csv',
        python_callable=ingest_csv,
        retries=1,
        retry_delay=timedelta(minutes=5),
    )

    quality_check_task = BranchPythonOperator(
        task_id='quality_check',
        python_callable=quality_check,
        retries=1,
        retry_delay=timedelta(minutes=5),
    )

    production_load_task = PythonOperator(
        task_id='production_load',
        python_callable=production_load,
        retries=1,
        retry_delay=timedelta(minutes=5),
    )

    quarantine_and_alert_task = PythonOperator(
        task_id='quarantine_and_alert',
        python_callable=quarantine_and_alert,
        retries=1,
        retry_delay=timedelta(minutes=5),
    )

    send_alert_email_task = EmailOperator(
        task_id='send_alert_email',
        to='data-stewards@company.com',
        subject='Data Quality Alert - Customer Data',
        html_content="""
        <h3>Data Quality Alert</h3>
        <p>The customer data batch has been quarantined due to quality issues.</p>
        """,
        retries=1,
        retry_delay=timedelta(minutes=5),
    )

    cleanup_task = PythonOperator(
        task_id='cleanup',
        python_callable=cleanup,
        retries=1,
        retry_delay=timedelta(minutes=5),
    )

    ingest_csv_task >> quality_check_task
    quality_check_task >> production_load_task
    quality_check_task >> quarantine_and_alert_task
    quarantine_and_alert_task >> send_alert_email_task
    production_load_task >> cleanup_task
    send_alert_email_task >> cleanup_task