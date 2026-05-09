"""
Data Quality Gate Pipeline

Ingests a customer CSV batch, assesses quality, routes the batch either to
production loading or quarantine, alerts data stewards on the quarantine path,
and converges at cleanup.
"""

from datetime import datetime, timedelta

from airflow import DAG
from airflow.operators.python import BranchPythonOperator, PythonOperator
from airflow.utils.trigger_rule import TriggerRule

# Configuration constants
CSV_FILE_PATH = '/data/raw/customers_20240101.csv'
QUALITY_THRESHOLD = 0.8
EMAIL_RECIPIENTS = 'data-stewards@company.com'
EMAIL_SUBJECT = 'Data Quality Alert - Customer Data'

# Default arguments for all tasks
default_args = {
    'owner': 'airflow',
    'retries': 1,
    'retry_delay': timedelta(minutes=5),
}


def ingest_csv(**context):
    """
    Load raw customer CSV data from the source location.

    Returns ingested customer records via XCom.
    """
    import csv
    import os

    data = []
    if os.path.exists(CSV_FILE_PATH):
        with open(CSV_FILE_PATH, 'r') as f:
            reader = csv.DictReader(f)
            data = [row for row in reader]
    else:
        # Generate sample data for demonstration when file not found
        data = [{'id': i, 'name': f'customer_{i}', 'value': i * 10} for i in range(100)]

    context['ti'].xcom_push(key='ingest_data', value=data)
    return data


def quality_check(**context):
    """
    Calculate data-quality score and produce routing decision.

    Returns the task_id of the next task to execute based on quality assessment.
    """
    ti = context['ti']
    ingest_data = ti.xcom_pull(task_ids='ingest_csv', key='ingest_data')

    # Calculate quality score (placeholder logic)
    # In production, assess completeness, accuracy, consistency, etc.
    record_count = len(ingest_data) if ingest_data else 0

    # Placeholder: compute quality score based on data presence
    quality_score = 0.85 if record_count > 0 else 0.0

    # Determine routing based on quality threshold
    if quality_score >= QUALITY_THRESHOLD:
        decision = 'production_load'
    else:
        decision = 'quarantine_and_alert'

    ti.xcom_push(key='quality_decision', value=decision)
    ti.xcom_push(key='quality_score', value=quality_score)

    return decision


def production_load(**context):
    """
    Load high-quality records to production destination.

    Returns production load completion status via XCom.
    """
    ti = context['ti']
    ingest_data = ti.xcom_pull(task_ids='ingest_csv', key='ingest_data')

    # Placeholder implementation for production loading
    records_loaded = len(ingest_data) if ingest_data else 0

    production_load_status = {
        'status': 'success',
        'records_loaded': records_loaded,
        'destination': 'production',
        'timestamp': datetime.now().isoformat()
    }

    ti.xcom_push(key='production_load_status', value=production_load_status)
    return production_load_status


def quarantine_and_alert(**context):
    """
    Move low-quality records to quarantine area for follow-up.

    Returns quarantine completion status via XCom.
    """
    ti = context['ti']
    ingest_data = ti.xcom_pull(task_ids='ingest_csv', key='ingest_data')

    # Placeholder implementation for quarantine
    records_quarantined = len(ingest_data) if ingest_data else 0

    quarantine_status = {
        'status': 'quarantined',
        'records_quarantined': records_quarantined,
        'quarantine_location': '/data/quarantine/',
        'timestamp': datetime.now().isoformat()
    }

    ti.xcom_push(key='quarantine_status', value=quarantine_status)
    return quarantine_status


def send_alert_email(**context):
    """
    Notify data stewards that the batch was quarantined.

    Returns email confirmation via XCom.
    """
    ti = context['ti']
    quarantine_status = ti.xcom_pull(task_ids='quarantine_and_alert', key='quarantine_status')

    # Email notification implementation
    # In production, integrate with email service or use EmailOperator
    quality_alert_confirmation = {
        'to': EMAIL_RECIPIENTS,
        'subject': EMAIL_SUBJECT,
        'status': 'sent',
        'quarantine_details': quarantine_status,
        'timestamp': datetime.now().isoformat()
    }

    # Log the notification (would send actual email in production)
    print(f"Sending email to {EMAIL_RECIPIENTS}")
    print(f"Subject: {EMAIL_SUBJECT}")
    print(f"Quarantine details: {quarantine_status}")

    ti.xcom_push(key='quality_alert_confirmation', value=quality_alert_confirmation)
    return quality_alert_confirmation


def cleanup(**context):
    """
    Remove temporary resources after either branch completes.

    Returns cleanup completion status via XCom.
    """
    ti = context['ti']

    # Pull status from whichever branch completed
    production_load_status = ti.xcom_pull(
        task_ids='production_load', key='production_load_status'
    )
    quality_alert_confirmation = ti.xcom_pull(
        task_ids='send_alert_email', key='quality_alert_confirmation'
    )

    # Placeholder implementation for cleanup
    cleanup_status = {
        'status': 'completed',
        'production_load_status': production_load_status,
        'quality_alert_confirmation': quality_alert_confirmation,
        'timestamp': datetime.now().isoformat()
    }

    print("Cleanup completed. Temporary resources removed.")
    ti.xcom_push(key='cleanup_status', value=cleanup_status)
    return cleanup_status


# Define the DAG
with DAG(
    dag_id='data_quality_gate',
    default_args=default_args,
    description='Ingest customer CSV batch, assess quality, route to production or quarantine, and cleanup',
    schedule_interval='@daily',
    start_date=datetime(2024, 1, 1),
    catchup=False,
    tags=['data_quality', 'branch_merge'],
) as dag:

    # Task definitions
    ingest_csv_task = PythonOperator(
        task_id='ingest_csv',
        python_callable=ingest_csv,
    )

    quality_check_task = BranchPythonOperator(
        task_id='quality_check',
        python_callable=quality_check,
    )

    production_load_task = PythonOperator(
        task_id='production_load',
        python_callable=production_load,
    )

    quarantine_and_alert_task = PythonOperator(
        task_id='quarantine_and_alert',
        python_callable=quarantine_and_alert,
    )

    send_alert_email_task = PythonOperator(
        task_id='send_alert_email',
        python_callable=send_alert_email,
    )

    cleanup_task = PythonOperator(
        task_id='cleanup',
        python_callable=cleanup,
        trigger_rule=TriggerRule.ALL_DONE,
    )

    # Define explicit dependencies
    # Entry: ingest_csv -> quality_check
    # Branch: quality_check -> production_load OR quarantine_and_alert
    # Merge: production_load -> cleanup AND send_alert_email -> cleanup
    ingest_csv_task >> quality_check_task >> [production_load_task, quarantine_and_alert_task]
    production_load_task >> cleanup_task
    quarantine_and_alert_task >> send_alert_email_task >> cleanup_task