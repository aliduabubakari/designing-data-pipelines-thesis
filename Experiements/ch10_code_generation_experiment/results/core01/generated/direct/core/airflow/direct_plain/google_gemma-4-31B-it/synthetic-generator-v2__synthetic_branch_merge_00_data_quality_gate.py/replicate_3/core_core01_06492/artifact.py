import datetime
import logging
from airflow import DAG
from airflow.operators.python import PythonOperator, BranchPythonOperator
from airflow.operators.email import EmailOperator
from airflow.utils.trigger_rule import TriggerRule

# Default arguments as per pipeline description
default_args = {
    'owner': 'airflow',
    'depends_on_past': False,
    'start_date': datetime.datetime(2024, 1, 1),
    'email_on_failure': False,
    'email_on_retry': False,
    'retries': 1,
    'retry_delay': datetime.timedelta(minutes=5),
}

def ingest_csv_func(**kwargs):
    """Load raw customer CSV data from the source location."""
    file_path = '/data/raw/customers_20240101.csv'
    logging.info(f"Ingesting data from {file_path}")
    # Simulating ingestion and pushing to XCom
    ingest_data = f"Data from {file_path} loaded successfully"
    kwargs['ti'].xcom_push(key='ingest_data', value=ingest_data)
    return ingest_data

def quality_check_func(**kwargs):
    """Calculate a data-quality score and produce a routing decision."""
    ti = kwargs['ti']
    ingest_data = ti.xcom_pull(key='ingest_data', task_ids='ingest_csv')
    logging.info(f"Performing quality check on: {ingest_data}")
    
    # Simulated quality logic: 1 for production, 0 for quarantine
    # In a real scenario, this would involve pandas/sql validation
    import random
    quality_score = random.choice(['production', 'quarantine'])
    logging.info(f"Quality decision: {quality_score}")
    
    if quality_score == 'production':
        return 'production_load'
    else:
        return 'quarantine_and_alert'

def production_load_func(**kwargs):
    """Load high-quality records to the production destination."""
    ti = kwargs['ti']
    ingest_data = ti.xcom_pull(key='ingest_data', task_ids='ingest_csv')
    logging.info(f"Loading data to production: {ingest_data}")
    status = "production_load_success"
    ti.xcom_push(key='production_load_status', value=status)
    return status

def quarantine_and_alert_func(**kwargs):
    """Move low-quality records into a quarantine area for follow-up."""
    ti = kwargs['ti']
    ingest_data = ti.xcom_pull(key='ingest_data', task_ids='ingest_csv')
    logging.info(f"Quarantining data: {ingest_data}")
    status = "quarantine_success"
    ti.xcom_push(key='quarantine_status', value=status)
    return status

def cleanup_func(**kwargs):
    """Remove temporary resources after either branch completes."""
    logging.info("Cleaning up temporary resources...")
    return "cleanup_status_success"

with DAG(
    dag_id='synthetic-generator-v2__synthetic_branch_merge_00_data_quality_gate',
    name='data_quality_gate',
    schedule_interval='@daily',
    start_date=datetime.datetime(2024, 1, 1),
    catchup=False,
    default_args=default_args,
    tags=['data_quality', 'batch'],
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
        html_content='The customer data batch has failed quality checks and has been moved to quarantine.',
    )

    cleanup = PythonOperator(
        task_id='cleanup',
        python_callable=cleanup_func,
        trigger_rule=TriggerRule.ONE_SUCCESS,  # Converge if either path succeeded
    )

    # Topology: ingest_csv -> quality_check -> (production_load OR quarantine_and_alert -> send_alert_email) -> cleanup
    ingest_csv >> quality_check
    quality_check >> production_load >> cleanup
    quality_check >> quarantine_and_alert >> send_alert_email >> cleanup