from datetime import datetime
from airflow import DAG
from airflow.operators.python import PythonOperator, BranchPythonOperator
from airflow.operators.empty import EmptyOperator
from airflow.sensors.filesystem import FileSensor

def analyze_transactions():
    """Analyze transaction batch and calculate risk score."""
    # Implementation would read transaction_batch.csv and compute risk_score
    print("Analyzing transactions and computing risk score")
    return "risk_score_value"

def route_transaction(**kwargs):
    """Apply routing logic based on risk score."""
    ti = kwargs['ti']
    risk_score = ti.xcom_pull(task_ids='analyze_transactions')
    
    # Default threshold logic - adjust as needed
    if risk_score and float(risk_score) > 0.7:  # Example threshold
        return 'route_to_manual_review'
    else:
        return 'route_to_auto_approve'

def manual_review_process():
    """Process high-risk transactions through manual review."""
    print("Processing transactions through manual review")
    return "manual_review_completed"

def auto_approve_process():
    """Auto-approve low-risk transactions."""
    print("Auto-approving transactions")
    return "auto_approval_completed"

def send_notification(**kwargs):
    """Send final processing notification."""
    ti = kwargs['ti']
    manual_status = ti.xcom_pull(task_ids='route_to_manual_review')
    auto_status = ti.xcom_pull(task_ids='route_to_auto_approve')
    print(f"Sending notification. Manual: {manual_status}, Auto: {auto_status}")
    return "notification_sent"

default_args = {
    'retries': 2,
    'retry_delay': 'PT5M',
    'start_date': datetime(2024, 1, 1)
}

with DAG(
    dag_id='fraud_detection_triage',
    default_args=default_args,
    schedule_interval='@daily',
    catchup=False,
    tags=['fraud_detection']
) as dag:
    
    # Sensor to wait for transaction file
    wait_for_transactions = FileSensor(
        task_id='wait_for_transactions',
        filepath='transaction_batch.csv',
        mode='reschedule'
    )
    
    analyze_transactions_task = PythonOperator(
        task_id='analyze_transactions',
        python_callable=analyze_transactions,
        retries=2,
        retry_delay='PT5M'
    )
    
    route_transaction_task = BranchPythonOperator(
        task_id='route_transaction',
        python_callable=route_transaction,
        retries=2,
        retry_delay='PT5M'
    )
    
    route_to_manual_review_task = PythonOperator(
        task_id='route_to_manual_review',
        python_callable=manual_review_process,
        retries=2,
        retry_delay='PT5M'
    )
    
    route_to_auto_approve_task = PythonOperator(
        task_id='route_to_auto_approve',
        python_callable=auto_approve_process,
        retries=2,
        retry_delay='PT5M'
    )
    
    send_notification_task = PythonOperator(
        task_id='send_notification',
        python_callable=send_notification,
        retries=2,
        retry_delay='PT5M'
    )
    
    # Set up dependencies
    wait_for_transactions >> analyze_transactions_task
    analyze_transactions_task >> route_transaction_task
    route_transaction_task >> [route_to_manual_review_task, route_to_auto_approve_task]
    [route_to_manual_review_task, route_to_auto_approve_task] >> send_notification_task