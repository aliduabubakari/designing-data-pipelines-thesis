import os
from datetime import datetime, timedelta
from airflow import DAG
from airflow.operators.python import PythonOperator, BranchPythonOperator
from airflow.operators.email import EmailOperator
from airflow.utils.trigger_rule import TriggerRule

# Default arguments for the DAG
default_args = {
    'owner': 'airflow',
    'depends_on_past': False,
    'start_date': datetime(2024, 1, 1),
    'email_on_failure': False,
    'email_on_retry': False,
    'retries': 1,
    'retry_delay': timedelta(minutes=5),
}

# Mock functions to simulate the pipeline logic
def ingest_csv_func(**kwargs):
    file_path = '/data/raw/customers_20240101.csv'
    print(f"Ingesting CSV from {file_path}")
    # Simulate loading data and pushing to XCom
    ingest_data = {"records": 1000, "source": file_path}
    return ingest_data

def quality_check_func(**kwargs):
    ti = kwargs['ti']
    ingest_data = ti.xcom_pull(task_ids='ingest_csv')
    print(f"Performing quality check on data: {ingest_data}")
    
    # Logic to determine quality (simulated)
    # In a real scenario, this would calculate a score
    quality_score = 85  # Example score
    threshold = 80
    
    if quality_score >= threshold:
        print("Quality check passed. Routing to production_load.")
        return 'production_load'
    else:
        print("Quality check failed. Routing to quarantine_and_alert.")
        return 'quarantine_and_alert'

def production_load_func(**kwargs):
    ti = kwargs['ti']
    ingest_data = ti.xcom_pull(task_ids='ingest_csv')
    print(f"Loading high-quality records to production: {ingest_data}")
    return "production_load_success"

def quarantine_and_alert_func(**kwargs):
    ti = kwargs['ti']
    ingest_data = ti.xcom_pull(task_ids='ingest_csv')
    print(f"Moving low-quality records to quarantine: {ingest_data}")
    return "quarantine_success"

def cleanup_func(**kwargs):
    print("Cleaning up temporary resources...")
    return "cleanup_success"

with DAG(
    dag_id='synthetic-generator-v2__synthetic_branch_merge_00_data_quality_gate',
    default_args=default_args,
    description='Ingest customer CSV, assess quality, and route to production or quarantine',
    schedule_interval='@daily',
    catchup=False,
    tags=['data_quality'],
) as dag:

    ingest_csv = PythonOperator(
        task_id='ingest_csv',
        python_callable=ingest_csv_func,
    )

    quality_check = BranchPythonOperator(
        task_id='quality_check',
        python_callable=quality_check_func,
    )

    production_load = PythonOperator(
        task_id='production_load',
        python_callable=production_load_func,
    )

    quarantine_and_alert = PythonOperator(
        task_id='quarantine_and_alert',
        python_callable=quarantine_and_alert_func,
    )

    send_alert_email = EmailOperator(
        task_id='send_alert_email',
        to='data-stewards@company.com',
        subject='Data Quality Alert - Customer Data',
        html_content='The customer data batch has been quarantined due to low quality scores.',
    )

    cleanup = PythonOperator(
        task_id='cleanup',
        python_callable=cleanup_func,
        trigger_rule=TriggerRule.ONE_SUCCESS,  # Ensure cleanup runs if either branch succeeds
    )

    # Define dependencies
    ingest_csv >> quality_check
    quality_check >> [production_load, quarantine_and_alert]
    quarantine_and_alert >> send_alert_email
    
    production_load >> cleanup
    send_alert_email >> cleanup