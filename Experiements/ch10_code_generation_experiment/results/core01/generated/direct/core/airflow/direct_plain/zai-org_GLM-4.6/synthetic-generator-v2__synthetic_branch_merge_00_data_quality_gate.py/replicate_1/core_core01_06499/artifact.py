from __future__ import annotations

import pendulum
from airflow.models.dag import DAG
from airflow.operators.python import PythonOperator, BranchPythonOperator
from airflow.operators.email import EmailOperator
from airflow.utils.trigger_rule import TriggerRule


def ingest_csv():
    """Load raw customer CSV data from the source location."""
    import pandas as pd
    import os
    
    file_path = "/data/raw/customers_20240101.csv"
    
    # Simulate CSV ingestion
    if os.path.exists(file_path):
        df = pd.read_csv(file_path)
        # Store in XCom for downstream tasks
        return df.to_dict('records')
    else:
        # Create sample data if file doesn't exist
        sample_data = [
            {"customer_id": "C001", "name": "John Doe", "email": "john@example.com", "age": 30},
            {"customer_id": "C002", "name": "Jane Smith", "email": "jane@example.com", "age": 25},
            {"customer_id": "C003", "name": "Bob Johnson", "email": None, "age": None},
        ]
        return sample_data


def quality_check(ti):
    """Calculate data-quality score and produce routing decision."""
    # Get ingested data from XCom
    ingest_data = ti.xcom_pull(task_ids='ingest_csv')
    
    # Simple quality check logic
    total_records = len(ingest_data)
    complete_records = 0
    
    for record in ingest_data:
        if record.get('email') and record.get('age'):
            complete_records += 1
    
    quality_score = complete_records / total_records if total_records > 0 else 0
    
    # Store quality decision in XCom
    ti.xcom_push(key='quality_score', value=quality_score)
    
    # Route based on quality threshold (80%)
    if quality_score >= 0.8:
        return 'production_load'
    else:
        return 'quarantine_and_alert'


def production_load(ti):
    """Load high-quality records to the production destination."""
    ingest_data = ti.xcom_pull(task_ids='ingest_csv')
    
    # Simulate production load
    loaded_count = len(ingest_data)
    
    # Store load status
    return f"Loaded {loaded_count} records to production"


def quarantine_and_alert(ti):
    """Move low-quality records into a quarantine area for follow-up."""
    ingest_data = ti.xcom_pull(task_ids='ingest_csv')
    
    # Simulate quarantine process
    quarantined_count = len(ingest_data)
    
    # Store quarantine status
    return f"Quarantined {quarantined_count} records"


def cleanup(ti):
    """Remove temporary resources after either branch completes."""
    # Get statuses from both possible paths
    production_status = ti.xcom_pull(task_ids='production_load')
    quarantine_status = ti.xcom_pull(task_ids='quarantine_and_alert')
    
    # Perform cleanup based on which path was taken
    if production_status:
        return f"Cleanup completed after production: {production_status}"
    elif quarantine_status:
        return f"Cleanup completed after quarantine: {quarantine_status}"
    else:
        return "Cleanup completed with no prior status"


with DAG(
    dag_id="synthetic-generator-v2__synthetic_branch_merge_00_data_quality_gate",
    dag_display_name="data_quality_gate",
    start_date=pendulum.datetime(2024, 1, 1, tz="UTC"),
    schedule_interval="@daily",
    catchup=False,
    tags=["data_quality", "branch_merge"],
    default_args={
        "retries": 1,
        "retry_delay": pendulum.duration(minutes=5),
    },
    description="Ingest customer CSV batch, assess quality, route to production or quarantine",
) as dag:
    
    ingest_csv_task = PythonOperator(
        task_id="ingest_csv",
        python_callable=ingest_csv,
    )
    
    quality_check_task = BranchPythonOperator(
        task_id="quality_check",
        python_callable=quality_check,
    )
    
    production_load_task = PythonOperator(
        task_id="production_load",
        python_callable=production_load,
    )
    
    quarantine_and_alert_task = PythonOperator(
        task_id="quarantine_and_alert",
        python_callable=quarantine_and_alert,
    )
    
    send_alert_email_task = EmailOperator(
        task_id="send_alert_email",
        to="data-stewards@company.com",
        subject="Data Quality Alert - Customer Data",
        html_content="""
        <h3>Data Quality Alert</h3>
        <p>The customer data batch has been quarantined due to quality issues.</p>
        <p>Please review the quarantined records and take appropriate action.</p>
        """,
    )
    
    cleanup_task = PythonOperator(
        task_id="cleanup",
        python_callable=cleanup,
        trigger_rule=TriggerRule.NONE_FAILED_MIN_ONE_SUCCESS,
    )
    
    # Define dependencies
    ingest_csv_task >> quality_check_task
    quality_check_task >> [production_load_task, quarantine_and_alert_task]
    quarantine_and_alert_task >> send_alert_email_task
    [production_load_task, send_alert_email_task] >> cleanup_task