"""
Data Quality Gate Pipeline

Ingest a customer CSV batch, assess quality, route the batch either to
production loading or quarantine, alert data stewards on the quarantine path,
and converge at cleanup.
"""

from datetime import datetime, timedelta
from airflow import DAG
from airflow.operators.python import PythonOperator, BranchPythonOperator

# Default arguments
default_args = {
    'owner': 'airflow',
    'retries': 1,
    'retry_delay': timedelta(minutes=5),
}

# Quality threshold for routing decision
QUALITY_THRESHOLD = 80


def ingest_csv(**context):
    """Load raw customer CSV data from the source location."""
    execution_date = context['ds_nodash']
    file_path = f'/data/raw/customers_{execution_date}.csv'

    # Simulate CSV ingestion
    print(f"Ingesting CSV from {file_path}")

    # In production, actual file reading would occur here
    ingest_data = {
        'file_path': file_path,
        'records_count': 100,
        'execution_date': execution_date,
    }

    context['ti'].xcom_push(key='ingest_data', value=ingest_data)
    return ingest_data


def quality_check(**context):
    """Calculate data-quality score and produce a routing decision."""
    ti = context['ti']
    ingest_data = ti.xcom_pull(task_ids='ingest_csv', key='ingest_data')

    # Simulate quality scoring logic
    # In production, this would analyze actual data quality metrics
    quality_score = 85  # Example: calculated from data validation rules

    # Determine routing based on quality threshold
    if quality_score >= QUALITY_THRESHOLD:
        routing_decision = 'production_load'
    else:
        routing_decision = 'quarantine_and_alert'

    # Push quality metrics to XCom
    ti.xcom_push(key='quality_decision', value=routing_decision)
    ti.xcom_push(key='quality_score', value=quality_score)

    print(f"Quality score: {quality_score}")
    print(f"Routing decision: {routing_decision}")

    return routing_decision


def production_load(**context):
    """Load high-quality records to the production destination."""
    ti = context['ti']
    ingest_data = ti.xcom_pull(task_ids='ingest_csv', key='ingest_data')

    records_count = ingest_data.get('records_count', 0)
    print(f"Loading {records_count} records to production destination")

    # In production, actual database/data warehouse loading would occur here
    production_load_status = {
        'status': 'success',
        'records_loaded': records_count,
        'timestamp': context['ts'],
    }

    ti.xcom_push(key='production_load_status', value=production_load_status)
    return production_load_status


def quarantine_and_alert(**context):
    """Move low-quality records into a quarantine area for follow-up."""
    ti = context['ti']
    ingest_data = ti.xcom_pull(task_ids='ingest_csv', key='ingest_data')

    records_count = ingest_data.get('records_count', 0)
    print(f"Quarantining {records_count} records for data steward review")

    # In production, actual quarantine storage would occur here
    quarantine_status = {
        'status': 'quarantined',
        'records_quarantined': records_count,
        'quarantine_location': '/data/quarantine/',
        'timestamp': context['ts'],
    }

    ti.xcom_push(key='quarantine_status', value=quarantine_status)
    return quarantine_status


def send_alert_email(**context):
    """Notify data stewards that the batch was quarantined."""
    ti = context['ti']
    quarantine_status = ti.xcom_pull(
        task_ids='quarantine_and_alert', key='quarantine_status'
    )

    # Email parameters
    to_email = 'data-stewards@company.com'
    subject = 'Data Quality Alert - Customer Data'

    print(f"Sending alert email to: {to_email}")
    print(f"Subject: {subject}")
    print(f"Quarantine details: {quarantine_status}")

    # In production, this would use SMTP or an email service API
    quality_alert_confirmation = {
        'email_sent': True,
        'to': to_email,
        'subject': subject,
        'quarantine_records': quarantine_status.get('records_quarantined', 0),
        'timestamp': context['ts'],
    }

    ti.xcom_push(key='quality_alert_confirmation', value=quality_alert_confirmation)
    return quality_alert_confirmation


def cleanup(**context):
    """Remove temporary resources after either branch completes."""
    ti = context['ti']

    # Check which branch was executed
    production_status = ti.xcom_pull(
        task_ids='production_load', key='production_load_status'
    )
    alert_confirmation = ti.xcom_pull(
        task_ids='send_alert_email', key='quality_alert_confirmation'
    )

    print("Cleaning up temporary resources")

    if production_status:
        records = production_status.get('records_loaded', 0)
        print(f"Production path completed: {records} records loaded")

    if alert_confirmation:
        records = alert_confirmation.get('quarantine_records', 0)
        print(f"Quarantine path completed: {records} records quarantined")

    cleanup_status = {
        'status': 'completed',
        'timestamp': context['ts'],
    }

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
    tags=['data_quality', 'branch_merge', 'batch'],
) as dag:

    # Task: Ingest CSV
    ingest_csv_task = PythonOperator(
        task_id='ingest_csv',
        python_callable=ingest_csv,
    )

    # Task: Quality Check (Branching)
    quality_check_task = BranchPythonOperator(
        task_id='quality_check',
        python_callable=quality_check,
    )

    # Task: Production Load (Branch 1)
    production_load_task = PythonOperator(
        task_id='production_load',
        python_callable=production_load,
    )

    # Task: Quarantine and Alert (Branch 2)
    quarantine_and_alert_task = PythonOperator(
        task_id='quarantine_and_alert',
        python_callable=quarantine_and_alert,
    )

    # Task: Send Alert Email (Branch 2 continuation)
    send_alert_email_task = PythonOperator(
        task_id='send_alert_email',
        python_callable=send_alert_email,
    )

    # Task: Cleanup (Merge point)
    cleanup_task = PythonOperator(
        task_id='cleanup',
        python_callable=cleanup,
        trigger_rule='none_failed_min_one_success',
    )

    # Define task dependencies
    # Entry point -> Quality check
    ingest_csv_task >> quality_check_task

    # Branching from quality check
    quality_check_task >> [production_load_task, quarantine_and_alert_task]

    # Production path to cleanup
    production_load_task >> cleanup_task

    # Quarantine path: quarantine -> alert -> cleanup
    quarantine_and_alert_task >> send_alert_email_task >> cleanup_task