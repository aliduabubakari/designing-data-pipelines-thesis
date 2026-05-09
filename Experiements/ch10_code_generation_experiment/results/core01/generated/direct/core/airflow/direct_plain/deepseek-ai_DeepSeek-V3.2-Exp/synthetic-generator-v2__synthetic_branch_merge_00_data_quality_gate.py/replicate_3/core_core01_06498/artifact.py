from datetime import datetime, timedelta
from airflow import DAG
from airflow.operators.python import PythonOperator, BranchPythonOperator
from airflow.operators.email import EmailOperator
from airflow.operators.dummy import DummyOperator
from airflow.utils.task_group import TaskGroup
import pandas as pd
import logging
import os

default_args = {
    'owner': 'airflow',
    'depends_on_past': False,
    'start_date': datetime(2024, 1, 1),
    'retries': 1,
    'retry_delay': timedelta(minutes=5),
    'email_on_failure': False,
    'email_on_retry': False,
}

dag = DAG(
    'data_quality_gate',
    default_args=default_args,
    description='Data Quality Gate Pipeline for customer CSV batch',
    schedule_interval='@daily',
    catchup=False,
    tags=['data_quality', 'branch_merge'],
)

def ingest_csv(**context):
    """Load raw customer CSV data from source location."""
    file_path = '/data/raw/customers_20240101.csv'
    
    try:
        # Simulate reading CSV file
        df = pd.read_csv(file_path)
        logging.info(f"Successfully ingested {len(df)} records from {file_path}")
        
        # Store the dataframe in XCom for downstream tasks
        context['ti'].xcom_push(key='ingest_data', value=df.to_json())
        return f"Ingested {len(df)} records"
    except Exception as e:
        logging.error(f"Failed to ingest CSV from {file_path}: {e}")
        raise

def quality_check(**context):
    """Calculate data-quality score and produce routing decision."""
    ti = context['ti']
    ingest_data_json = ti.xcom_pull(task_ids='ingest_csv', key='ingest_data')
    
    if not ingest_data_json:
        raise ValueError("No data received from ingest_csv task")
    
    df = pd.read_json(ingest_data_json)
    
    # Simplified quality scoring logic
    # In real implementation, this would include more sophisticated checks
    total_records = len(df)
    null_count = df.isnull().sum().sum()
    quality_score = 1.0 - (null_count / (total_records * len(df.columns) if total_records > 0 else 1))
    
    # Threshold for routing decision (0.95 = 95% quality threshold)
    threshold = 0.95
    decision = "production_load" if quality_score >= threshold else "quarantine_and_alert"
    
    logging.info(f"Quality score: {quality_score:.3f}, Decision: {decision}")
    ti.xcom_push(key='quality_decision', value=decision)
    ti.xcom_push(key='quality_score', value=quality_score)
    
    return decision

def production_load(**context):
    """Load high-quality records to production destination."""
    ti = context['ti']
    ingest_data_json = ti.xcom_pull(task_ids='ingest_csv', key='ingest_data')
    
    if not ingest_data_json:
        raise ValueError("No data received from ingest_csv task")
    
    df = pd.read_json(ingest_data_json)
    
    # Simulate production load
    logging.info(f"Loading {len(df)} records to production destination")
    # In production, this would connect to actual database/warehouse
    
    ti.xcom_push(key='production_load_status', value='SUCCESS')
    return f"Production load completed for {len(df)} records"

def quarantine_and_alert(**context):
    """Move low-quality records into quarantine area."""
    ti = context['ti']
    ingest_data_json = ti.xcom_pull(task_ids='ingest_csv', key='ingest_data')
    
    if not ingest_data_json:
        raise ValueError("No data received from ingest_csv task")
    
    df = pd.read_json(ingest_data_json)
    
    # Simulate quarantine process
    logging.info(f"Quarantining {len(df)} records")
    # In production, this would move data to quarantine storage
    
    ti.xcom_push(key='quarantine_status', value='QUARANTINED')
    return f"Quarantined {len(df)} records"

def cleanup(**context):
    """Remove temporary resources after either branch completes."""
    ti = context['ti']
    
    # Check if production load was successful
    production_status = ti.xcom_pull(task_ids='production_load', key='production_load_status', default=None)
    
    # Check if alert was sent (only if quarantine path was taken)
    alert_confirmation = ti.xcom_pull(task_ids='send_alert_email', key='quality_alert_confirmation', default=None)
    
    # Simulate cleanup process
    logging.info("Cleaning up temporary resources")
    logging.info(f"Production status: {production_status}")
    logging.info(f"Alert confirmation: {alert_confirmation}")
    
    ti.xcom_push(key='cleanup_status', value='COMPLETED')
    return "Cleanup completed successfully"

# Task definitions
ingest_csv_task = PythonOperator(
    task_id='ingest_csv',
    python_callable=ingest_csv,
    retries=1,
    retry_delay=timedelta(minutes=5),
    dag=dag,
)

quality_check_task = BranchPythonOperator(
    task_id='quality_check',
    python_callable=quality_check,
    retries=1,
    retry_delay=timedelta(minutes=5),
    dag=dag,
)

production_load_task = PythonOperator(
    task_id='production_load',
    python_callable=production_load,
    retries=1,
    retry_delay=timedelta(minutes=5),
    dag=dag,
)

quarantine_and_alert_task = PythonOperator(
    task_id='quarantine_and_alert',
    python_callable=quarantine_and_alert,
    retries=1,
    retry_delay=timedelta(minutes=5),
    dag=dag,
)

send_alert_email_task = EmailOperator(
    task_id='send_alert_email',
    to='data-stewards@company.com',
    subject='Data Quality Alert - Customer Data',
    html_content="""
    <h3>Data Quality Alert</h3>
    <p>A customer data batch has been quarantined due to quality issues.</p>
    <p>Please review the quarantined data and take appropriate action.</p>
    """,
    retries=1,
    retry_delay=timedelta(minutes=5),
    dag=dag,
)

cleanup_task = PythonOperator(
    task_id='cleanup',
    python_callable=cleanup,
    retries=1,
    retry_delay=timedelta(minutes=5),
    trigger_rule='none_failed_min_one_success',
    dag=dag,
)

# Task dependencies
ingest_csv_task >> quality_check_task

# Branching dependencies
quality_check_task >> [production_load_task, quarantine_and_alert_task]

# Quarantine path dependencies
quarantine_and_alert_task >> send_alert_email_task

# Merge point dependencies
production_load_task >> cleanup_task
send_alert_email_task >> cleanup_task