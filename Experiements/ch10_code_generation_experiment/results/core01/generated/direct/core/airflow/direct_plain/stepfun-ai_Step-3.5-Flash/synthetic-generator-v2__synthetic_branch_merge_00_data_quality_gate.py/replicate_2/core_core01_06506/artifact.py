from datetime import datetime, timedelta
from airflow import DAG
from airflow.operators.python import PythonOperator, BranchPythonOperator
from airflow.operators.email import EmailOperator
from airflow.utils.trigger_rule import TriggerRule

default_args = {
    'retries': 1,
    'retry_delay': timedelta(minutes=5),
}

def ingest_csv(**context):
    """Load raw customer CSV data from source location."""
    file_path = '/data/raw/customers_20240101.csv'
    # Simulate reading CSV and returning data
    ingest_data = f"Data from {file_path}"
    context['ti'].xcom_push(key='ingest_data', value=ingest_data)
    return ingest_data

def quality_check(**context):
    """Calculate data-quality score and produce routing decision."""
    ti = context['ti']
    ingest_data = ti.xcom_pull(task_ids='ingest_csv', key='ingest_data')
    # Simulate quality scoring logic
    quality_score = 0.85  # Example score
    threshold = 0.80
    decision = 'production' if quality_score >= threshold else 'quarantine'
    ti.xcom_push(key='quality_decision', value=decision)
    return decision

def branch_decision(**context):
    """Branch based on quality decision."""
    ti = context['ti']
    decision = ti.xcom_pull(task_ids='quality_check', key='quality_decision')
    if decision == 'production':
        return 'production_load'
    else:
        return 'quarantine_and_alert'

def production_load(**context):
    """Load high-quality records to production destination."""
    ti = context['ti']
    ingest_data = ti.xcom_pull(task_ids='ingest_csv', key='ingest_data')
    # Simulate production load
    status = f"Production load completed for data: {ingest_data[:20]}..."
    ti.xcom_push(key='production_load_status', value=status)
    return status

def quarantine_and_alert(**context):
    """Move low-quality records into quarantine area."""
    ti = context['ti']
    ingest_data = ti.xcom_pull(task_ids='ingest_csv', key='ingest_data')
    # Simulate quarantine
    status = f"Quarantine completed for data: {ingest_data[:20]}..."
    ti.xcom_push(key='quarantine_status', value=status)
    return status

def send_alert_email(**context):
    """Notify data stewards that the batch was quarantined."""
    ti = context['ti']
    quarantine_status = ti.xcom_pull(task_ids='quarantine_and_alert', key='quarantine_status')
    # Simulate sending email - in production use EmailOperator or SMTP
    confirmation = f"Alert email sent. Quarantine status: {quarantine_status}"
    ti.xcom_push(key='quality_alert_confirmation', value=confirmation)
    return confirmation

def cleanup(**context):
    """Remove temporary resources after either branch completes."""
    ti = context['ti']
    production_status = ti.xcom_pull(task_ids='production_load', key='production_load_status')
    alert_confirmation = ti.xcom_pull(task_ids='send_alert_email', key='quality_alert_confirmation')
    
    # Determine which branch was taken
    branch_taken = 'production' if production_status else 'quarantine'
    status = f"Cleanup completed after {branch_taken} branch. " \
             f"Production status: {production_status or 'N/A'}. " \
             f"Alert confirmation: {alert_confirmation or 'N/A'}"
    ti.xcom_push(key='cleanup_status', value=status)
    return status

with DAG(
    'synthetic-generator-v2__synthetic_branch_merge_00_data_quality_gate',
    schedule_interval='@daily',
    start_date=datetime(2024, 1, 1),
    catchup=False,
    default_args=default_args,
    tags=['data_quality', 'branch_merge']
) as dag:

    ingest_csv_task = PythonOperator(
        task_id='ingest_csv',
        python_callable=ingest_csv,
        provide_context=True,
    )

    quality_check_task = PythonOperator(
        task_id='quality_check',
        python_callable=quality_check,
        provide_context=True,
    )

    branch_decision_task = BranchPythonOperator(
        task_id='branch_decision',
        python_callable=branch_decision,
        provide_context=True,
    )

    production_load_task = PythonOperator(
        task_id='production_load',
        python_callable=production_load,
        provide_context=True,
    )

    quarantine_and_alert_task = PythonOperator(
        task_id='quarantine_and_alert',
        python_callable=quarantine_and_alert,
        provide_context=True,
    )

    send_alert_email_task = PythonOperator(
        task_id='send_alert_email',
        python_callable=send_alert_email,
        provide_context=True,
    )

    cleanup_task = PythonOperator(
        task_id='cleanup',
        python_callable=cleanup,
        provide_context=True,
        trigger_rule=TriggerRule.ONE_SUCCESS,
    )

    # Define dependencies
    ingest_csv_task >> quality_check_task >> branch_decision_task
    branch_decision_task >> production_load_task >> cleanup_task
    branch_decision_task >> quarantine_and_alert_task >> send_alert_email_task >> cleanup_task