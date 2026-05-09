from datetime import datetime, timedelta
from airflow import DAG
from airflow.operators.python import PythonOperator, BranchPythonOperator
from airflow.operators.email import EmailOperator
from airflow.utils.trigger_rule import TriggerRule

# Default arguments based on pipeline description
default_args = {
    'owner': 'data_engineering',
    'depends_on_past': False,
    'start_date': datetime(2024, 1, 1),
    'email_on_failure': False,
    'email_on_retry': False,
    'retries': 1,
    'retry_delay': timedelta(minutes=5),
}

def ingest_csv_func(**kwargs):
    """Ingest CSV from /data/raw/customers_YYYYMMDD.csv"""
    # In a real scenario, this would use a FileSensor or specific hook
    # For this implementation, we simulate the ingestion logic
    input_file = f"/data/raw/customers_{kwargs['ds_nodash']}.csv"
    print(f"Ingesting data from {input_file}")
    return "ingest_data_payload"

def quality_check_branch_func(**kwargs):
    """Calculate quality score and return the next task ID (branching)"""
    # Simulating a quality score logic
    # In production, this would read 'ingest_data' and evaluate thresholds
    import random
    quality_score = random.uniform(0, 1)
    print(f"Quality score calculated: {quality_score}")
    
    if quality_score > 0.7:
        print("Quality check passed. Routing to production_load.")
        return "production_load"
    else:
        print("Quality check failed. Routing to quarantine_and_alert.")
        return "quarantine_and_alert"

def production_load_func(**kwargs):
    """Load high-quality records to production"""
    print("Loading high-quality records to production destination.")
    return "production_load_status_success"

def quarantine_and_alert_func(**kwargs):
    """Move low-quality records to quarantine"""
    print("Moving low-quality records to quarantine area.")
    return "quarantine_status_complete"

def cleanup_func(**kwargs):
    """Remove temporary resources after either branch completes"""
    print("Cleaning up temporary resources and finalizing pipeline.")
    return "cleanup_status_complete"

with DAG(
    dag_id='synthetic-generator-v2__synthetic_branch_merge_00_data_quality_gate',
    default_args=default_args,
    description='Ingest customer CSV, assess quality, and route to production or quarantine',
    schedule_interval='@daily',
    catchup=False,
    tags=['data_quality', 'batch'],
) as dag:

    ingest_csv = PythonOperator(
        task_id='ingest_csv',
        python_callable=ingest_csv_func,
    )

    quality_check = BranchPythonOperator(
        task_id='quality_check',
        python_callable=quality_check_branch_func,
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
        html_content='<p>The customer data batch has failed quality checks and has been moved to quarantine.</p>',
    )

    cleanup = PythonOperator(
        task_id='cleanup',
        python_callable=cleanup_func,
        # TriggerRule.ONE_SUCCESS ensures cleanup runs if either the production path OR the quarantine path succeeds
        trigger_rule=TriggerRule.ONE_SUCCESS,
    )

    # Define Dependencies
    ingest_csv >> quality_check
    
    # Branching paths
    quality_check >> production_load
    quality_check >> quarantine_and_alert
    
    # Quarantine path continuation
    quarantine_and_alert >> send_alert_email
    
    # Convergence at cleanup
    production_load >> cleanup
    send_alert_email >> cleanup