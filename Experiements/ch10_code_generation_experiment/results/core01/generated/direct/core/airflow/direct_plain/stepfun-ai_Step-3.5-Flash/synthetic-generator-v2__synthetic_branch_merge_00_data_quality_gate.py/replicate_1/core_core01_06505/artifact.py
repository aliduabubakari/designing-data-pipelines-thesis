from datetime import datetime, timedelta
from airflow import DAG
from airflow.operators.python import PythonOperator, BranchPythonOperator
from airflow.operators.email import EmailOperator
from airflow.utils.task_group import TaskGroup
from airflow.utils.trigger_rule import TriggerRule

default_args = {
    'retries': 1,
    'retry_delay': timedelta(minutes=5),
    'email_on_failure': False,
    'email_on_retry': False,
}

def ingest_csv_func(**context):
    """Ingest CSV file and push data to XCom."""
    import pandas as pd
    file_path = '/data/raw/customers_20240101.csv'
    df = pd.read_csv(file_path)
    context['ti'].xcom_push(key='ingest_data', value=df.to_json())
    return f"Ingested {len(df)} rows from {file_path}"

def quality_check_func(**context):
    """Calculate quality score and return branching decision."""
    import pandas as pd
    ti = context['ti']
    data_json = ti.xcom_pull(task_ids='ingest_csv', key='ingest_data')
    df = pd.read_json(data_json)
    
    # Calculate quality score (example: completeness across all columns)
    total_cells = df.shape[0] * df.shape[1]
    non_null_cells = df.count().sum()
    quality_score = non_null_cells / total_cells if total_cells > 0 else 0
    
    # Threshold for routing decision
    threshold = 0.95
    decision = 'high_quality' if quality_score >= threshold else 'low_quality'
    
    ti.xcom_push(key='quality_decision', value=decision)
    ti.xcom_push(key='quality_score', value=quality_score)
    
    if decision == 'high_quality':
        return 'production_load'
    else:
        return 'quarantine_and_alert'

def production_load_func(**context):
    """Load high-quality records to production."""
    import pandas as pd
    ti = context['ti']
    data_json = ti.xcom_pull(task_ids='ingest_csv', key='ingest_data')
    df = pd.read_json(data_json)
    
    # Simulate production load
    loaded_count = len(df)
    status = f"Loaded {loaded_count} records to production"
    ti.xcom_push(key='production_load_status', value=status)
    return status

def quarantine_and_alert_func(**context):
    """Move low-quality records to quarantine."""
    import pandas as pd
    import shutil
    import os
    ti = context['ti']
    data_json = ti.xcom_pull(task_ids='ingest_csv', key='ingest_data')
    df = pd.read_json(data_json)
    
    # Simulate quarantine by moving file
    quarantine_dir = '/data/quarantine'
    os.makedirs(quarantine_dir, exist_ok=True)
    quarantine_file = f"{quarantine_dir}/customers_quarantined_{datetime.now().strftime('%Y%m%d_%H%M%S')}.csv"
    df.to_csv(quarantine_file, index=False)
    
    status = f"Quarantined {len(df)} records to {quarantine_file}"
    ti.xcom_push(key='quarantine_status', value=status)
    return status

def send_alert_email_func(**context):
    """Send alert email to data stewards."""
    ti = context['ti']
    quarantine_status = ti.xcom_pull(task_ids='quarantine_and_alert', key='quarantine_status')
    quality_score = ti.xcom_pull(task_ids='quality_check', key='quality_score')
    
    subject = "Data Quality Alert - Customer Data"
    html_content = f"""
    <p>Customer data batch has been quarantined due to low quality.</p>
    <ul>
        <li>Quality Score: {quality_score:.2%}</li>
        <li>Quarantine Status: {quarantine_status}</li>
    </ul>
    <p>Please review the quarantined data.</p>
    """
    
    # EmailOperator handles the actual sending
    # We'll push confirmation to XCom for cleanup task
    context['ti'].xcom_push(key='quality_alert_confirmation', 
                           value=f"Alert sent to data-stewards@company.com: {subject}")
    return f"Alert email sent: {subject}"

def cleanup_func(**context):
    """Clean up temporary resources after either branch completes."""
    ti = context['ti']
    
    # Pull statuses from both possible paths
    production_status = ti.xcom_pull(task_ids='production_load', key='production_load_status')
    alert_confirmation = ti.xcom_pull(task_ids='send_alert_email', key='quality_alert_confirmation')
    
    # Determine which path was taken
    if production_status:
        path = "production"
        status = production_status
    else:
        path = "quarantine"
        status = alert_confirmation or "No alert confirmation found"
    
    cleanup_msg = f"Cleanup completed after {path} path. Status: {status}"
    ti.xcom_push(key='cleanup_status', value=cleanup_msg)
    return cleanup_msg

with DAG(
    dag_id='synthetic-generator-v2__synthetic_branch_merge_00_data_quality_gate',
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
        python_callable=ingest_csv_func,
        provide_context=True,
    )
    
    quality_check = BranchPythonOperator(
        task_id='quality_check',
        python_callable=quality_check_func,
        provide_context=True,
    )
    
    production_load = PythonOperator(
        task_id='production_load',
        python_callable=production_load_func,
        provide_context=True,
    )
    
    quarantine_and_alert = PythonOperator(
        task_id='quarantine_and_alert',
        python_callable=quarantine_and_alert_func,
        provide_context=True,
    )
    
    send_alert_email = PythonOperator(
        task_id='send_alert_email',
        python_callable=send_alert_email_func,
        provide_context=True,
    )
    
    cleanup = PythonOperator(
        task_id='cleanup',
        python_callable=cleanup_func,
        provide_context=True,
        trigger_rule=TriggerRule.ONE_SUCCESS,
    )
    
    # Define dependencies
    ingest_csv >> quality_check
    quality_check >> [production_load, quarantine_and_alert]
    production_load >> cleanup
    quarantine_and_alert >> send_alert_email >> cleanup