from airflow import DAG
from airflow.operators.python import PythonOperator, BranchPythonOperator
from airflow.operators.email import EmailOperator
from airflow.operators.dummy import DummyOperator
from airflow.utils.dates import days_ago
from datetime import datetime, timedelta
import pandas as pd
import os

default_args = {
    'owner': 'airflow',
    'depends_on_past': False,
    'start_date': days_ago(1),
    'retries': 1,
    'retry_delay': timedelta(minutes=5),
}

def ingest_csv(**kwargs):
    file_path = '/data/raw/customers_20240101.csv'
    if not os.path.exists(file_path):
        raise FileNotFoundError(f"Input file {file_path} not found")
    df = pd.read_csv(file_path)
    kwargs['ti'].xcom_push(key='ingest_data', value=df.to_json())

def quality_check(**kwargs):
    ti = kwargs['ti']
    data_json = ti.xcom_pull(key='ingest_data')
    df = pd.read_json(data_json)
    
    # Placeholder quality scoring logic - replace with actual business rules
    quality_score = 0.9  # Example score
    
    if quality_score >= 0.8:
        return 'production_load'
    else:
        return 'quarantine_and_alert'

def production_load(**kwargs):
    ti = kwargs['ti']
    data_json = ti.xcom_pull(key='ingest_data')
    df = pd.read_json(data_json)
    
    # Placeholder production load logic
    print(f"Loading {len(df)} records to production")
    kwargs['ti'].xcom_push(key='production_load_status', value='success')

def quarantine_and_alert(**kwargs):
    ti = kwargs['ti']
    data_json = ti.xcom_pull(key='ingest_data')
    df = pd.read_json(data_json)
    
    # Placeholder quarantine logic
    print(f"Quarantining {len(df)} records")
    kwargs['ti'].xcom_push(key='quarantine_status', value='quarantined')

def cleanup(**kwargs):
    ti = kwargs['ti']
    production_status = ti.xcom_pull(key='production_load_status', task_ids='production_load')
    alert_confirmation = ti.xcom_pull(key='quality_alert_confirmation', task_ids='send_alert_email')
    
    # Placeholder cleanup logic
    print("Cleaning up temporary resources")
    kwargs['ti'].xcom_push(key='cleanup_status', value='completed')

with DAG(
    'data_quality_gate',
    default_args=default_args,
    description='Data Quality Gate Pipeline for customer CSV processing',
    schedule_interval='@daily',
    catchup=False,
    tags=['data_quality', 'batch'],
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
        html_content='Customer data batch has been quarantined due to quality issues.',
        retries=1,
        retry_delay=timedelta(minutes=5),
    )

    cleanup_task = PythonOperator(
        task_id='cleanup',
        python_callable=cleanup,
        retries=1,
        retry_delay=timedelta(minutes=5),
    )

    # Set up dependencies
    ingest_csv_task >> quality_check_task
    quality_check_task >> production_load_task
    quality_check_task >> quarantine_and_alert_task
    quarantine_and_alert_task >> send_alert_email_task
    production_load_task >> cleanup_task
    send_alert_email_task >> cleanup_task