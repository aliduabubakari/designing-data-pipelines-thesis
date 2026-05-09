from airflow import DAG
from airflow.operators.python import PythonOperator, BranchPythonOperator
from airflow.operators.email import EmailOperator
from airflow.utils.trigger_rule import TriggerRule
from datetime import datetime, timedelta

default_args = {
    'retries': 1,
    'retry_delay': timedelta(minutes=5),
}

def ingest_csv_function(**context):
    """Load raw customer CSV data from source location."""
    import pandas as pd
    file_path = '/data/raw/customers_20240101.csv'
    df = pd.read_csv(file_path)
    records = df.to_dict('records')
    context['ti'].xcom_push(key='ingest_data', value=records)
    return f"Ingested {len(records)} records from {file_path}"

def determine_quality_branch(**context):
    """Calculate quality score and return routing decision."""
    ti = context['ti']
    ingest_data = ti.xcom_pull(task_ids='ingest_csv', key='ingest_data')
    
    # Placeholder quality scoring logic
    # In production, this would contain actual data quality checks
    if ingest_data and len(ingest_data) > 0:
        # Simple placeholder: check if first record has required fields
        first_record = ingest_data[0]
        required_fields = ['id', 'name', 'email']
        has_all_fields = all(field in first_record for field in required_fields)
        
        if has_all_fields:
            decision = 'production_load'
        else:
            decision = 'quarantine_and_alert'
    else:
        decision = 'quarantine_and_alert'
    
    ti.xcom_push(key='quality_decision', value=decision)
    return decision

def production_load_function(**context):
    """Load high-quality records to production destination."""
    ti = context['ti']
    ingest_data = ti.xcom_pull(task_ids='ingest_csv', key='ingest_data')
    
    # Placeholder production load logic
    # In production, this would write to actual production database
    record_count = len(ingest_data) if ingest_data else 0
    status = f"Loaded {record_count} high-quality records to production"
    ti.xcom_push(key='production_load_status', value=status)
    return status

def quarantine_and_alert_function(**context):
    """Move low-quality records into quarantine area."""
    ti = context['ti']
    ingest_data = ti.xcom_pull(task_ids='ingest_csv', key='ingest_data')
    
    # Placeholder quarantine logic
    # In production, this would move files to quarantine location
    record_count = len(ingest_data) if ingest_data else 0
    status = f"Moved {record_count} low-quality records to quarantine"
    ti.xcom_push(key='quarantine_status', value=status)
    return status

def cleanup_function(**context):
    """Remove temporary resources after either branch completes."""
    ti = context['ti']
    
    # Pull from whichever branch actually executed
    production_status = ti.xcom_pull(task_ids='production_load', key='production_load_status')
    alert_confirmation = ti.xcom_pull(task_ids='send_alert_email', key='quality_alert_confirmation')
    
    # Placeholder cleanup logic
    # In production, this would delete temp files, close connections, etc.
    status_parts = ["Cleanup completed"]
    if production_status:
        status_parts.append(f"Production: {production_status}")
    if alert_confirmation:
        status_parts.append(f"Alert: {alert_confirmation}")
    
    status = " | ".join(status_parts)
    ti.xcom_push(key='cleanup_status', value=status)
    return status

with DAG(
    'synthetic-generator-v2__synthetic_branch_merge_00_data_quality_gate',
    schedule_interval='@daily',
    start_date=datetime(2024, 1, 1),
    catchup=False,
    default_args=default_args,
    tags=['data_quality', 'branch_merge'],
    doc_md="""
    ## Data Quality Gate Pipeline
    Ingest customer CSV batch, assess quality, route to production or quarantine,
    alert stewards on quarantine path, and converge at cleanup.
    """
) as dag:

    ingest_csv = PythonOperator(
        task_id='ingest_csv',
        python_callable=ingest_csv_function,
        provide_context=True,
    )

    quality_check = BranchPythonOperator(
        task_id='quality_check',
        python_callable=determine_quality_branch,
        provide_context=True,
    )

    production_load = PythonOperator(
        task_id='production_load',
        python_callable=production_load_function,
        provide_context=True,
    )

    quarantine_and_alert = PythonOperator(
        task_id='quarantine_and_alert',
        python_callable=quarantine_and_alert_function,
        provide_context=True,
    )

    send_alert_email = EmailOperator(
        task_id='send_alert_email',
        to='data-stewards@company.com',
        subject='Data Quality Alert - Customer Data',
        html_content="""
        <p>Customer data batch has been quarantined due to quality issues.</p>
        <p>Quarantine status: {{ ti.xcom_pull(task_ids='quarantine_and_alert', key='quarantine_status') }}</p>
        <p>Please review and reprocess.</p>
        """,
        provide_context=True,
    )

    cleanup = PythonOperator(
        task_id='cleanup',
        python_callable=cleanup_function,
        provide_context=True,
        trigger_rule=TriggerRule.ONE_SUCCESS,
    )

    # Define dependencies
    ingest_csv >> quality_check
    quality_check >> [production_load, quarantine_and_alert]
    quarantine_and_alert >> send_alert_email
    production_load >> cleanup
    send_alert_email >> cleanup