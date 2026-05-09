"""
Data Quality Gate Pipeline

Pipeline ID: synthetic-generator-v2__synthetic_branch_merge_00_data_quality_gate.py
Purpose: Ingest a customer CSV batch, assess quality, route to production or quarantine,
         alert data stewards on quarantine path, and converge at cleanup.
"""

from datetime import datetime, timedelta
from airflow import DAG
from airflow.operators.python import PythonOperator, BranchPythonOperator
from airflow.utils.trigger_rule import TriggerRule

default_args = {
    'owner': 'airflow',
    'retries': 1,
    'retry_delay': timedelta(minutes=5),
}


def ingest_csv(**context):
    """Load raw customer CSV data from source location."""
    file_path = '/data/raw/customers_20240101.csv'
    print(f"Ingesting CSV from {file_path}")
    
    ingest_data = {
        'file_path': file_path,
        'records_count': 1000,
        'status': 'ingested'
    }
    
    context['ti'].xcom_push(key='ingest_data', value=ingest_data)
    return ingest_data


def quality_check(**context):
    """Calculate data-quality score and produce routing decision."""
    ti = context['ti']
    ingest_data = ti.xcom_pull(key='ingest_data', task_ids='ingest_csv')
    
    quality_score = 0.85
    threshold = 0.80
    
    quality_decision = {
        'quality_score': quality_score,
        'threshold': threshold,
        'passed': quality_score >= threshold
    }
    ti.xcom_push(key='quality_decision', value=quality_decision)
    
    if quality_score >= threshold:
        return 'production_load'
    else:
        return 'quarantine_and_alert'


def production_load(**context):
    """Load high-quality records to production destination."""
    ti = context['ti']
    ingest_data = ti.xcom_pull(key='ingest_data', task_ids='ingest_csv')
    
    records_count = ingest_data.get('records_count', 0) if ingest_data else 0
    print(f"Loading {records_count} records to production")
    
    production_load_status = {
        'status': 'success',
        'records_loaded': records_count,
        'destination': 'production'
    }
    ti.xcom_push(key='production_load_status', value=production_load_status)
    return production_load_status


def quarantine_and_alert(**context):
    """Move low-quality records to quarantine area for follow-up."""
    ti = context['ti']
    ingest_data = ti.xcom_pull(key='ingest_data', task_ids='ingest_csv')
    
    records_count = ingest_data.get('records_count', 0) if ingest_data else 0
    print(f"Quarantining {records_count} records")
    
    quarantine_status = {
        'status': 'quarantined',
        'records_quarantined': records_count,
        'quarantine_location': '/data/quarantine/'
    }
    ti.xcom_push(key='quarantine_status', value=quarantine_status)
    return quarantine_status


def send_alert_email(**context):
    """Notify data stewards that the batch was quarantined."""
    ti = context['ti']
    quarantine_status = ti.xcom_pull(key='quarantine_status', task_ids='quarantine_and_alert')
    
    to = 'data-stewards@company.com'
    subject = 'Data Quality Alert - Customer Data'
    
    print(f"Sending alert email to: {to}")
    print(f"Subject: {subject}")
    print(f"Quarantine details: {quarantine_status}")
    
    quality_alert_confirmation = {
        'email_sent': True,
        'to': to,
        'subject': subject,
        'timestamp': datetime.now().isoformat()
    }
    
    ti.xcom_push(key='quality_alert_confirmation', value=quality_alert_confirmation)
    return quality_alert_confirmation


def cleanup(**context):
    """Remove temporary resources after either branch completes."""
    ti = context['ti']
    
    production_status = ti.xcom_pull(key='production_load_status', task_ids='production_load')
    alert_confirmation = ti.xcom_pull(key='quality_alert_confirmation', task_ids='send_alert_email')
    
    print("Cleaning up temporary resources")
    if production_status:
        print(f"Production load status: {production_status}")
    if alert_confirmation:
        print(f"Alert confirmation: {alert_confirmation}")
    
    cleanup_status = {
        'status': 'cleaned',
        'timestamp': datetime.now().isoformat()
    }
    ti.xcom_push(key='cleanup_status', value=cleanup_status)
    return cleanup_status


with DAG(
    dag_id='data_quality_gate',
    schedule_interval='@daily',
    start_date=datetime(2024, 1, 1),
    catchup=False,
    default_args=default_args,
    description='Data Quality Gate Pipeline - Ingest, assess quality, route to production or quarantine',
) as dag:
    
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
        trigger_rule=TriggerRule.ONE_SUCCESS,
    )
    
    ingest_csv_task >> quality_check_task
    quality_check_task >> [production_load_task, quarantine_and_alert_task]
    production_load_task >> cleanup_task
    quarantine_and_alert_task >> send_alert_email_task >> cleanup_task