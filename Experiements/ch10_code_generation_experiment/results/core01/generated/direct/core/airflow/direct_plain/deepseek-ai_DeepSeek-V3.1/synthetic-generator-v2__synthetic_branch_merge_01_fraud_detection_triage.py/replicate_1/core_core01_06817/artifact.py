from datetime import datetime, timedelta
from airflow import DAG
from airflow.operators.python import PythonOperator, BranchPythonOperator
from airflow.sensors.filesystem import FileSensor

def analyze_transactions_func(**kwargs):
    # Placeholder for transaction analysis logic
    # Input: transaction_batch.csv
    # Output: risk_score
    print("Analyzing transactions and computing risk score")
    risk_score = 0.5  # Example value
    return risk_score

def route_transaction_func(**kwargs):
    ti = kwargs['ti']
    risk_score = ti.xcom_pull(task_ids='analyze_transactions')
    # Example routing logic: if risk_score > 0.7, route to manual review
    if risk_score > 0.7:
        return 'route_to_manual_review'
    else:
        return 'route_to_auto_approve'

def route_to_manual_review_func(**kwargs):
    # Placeholder for manual review process
    print("Routing to manual review")
    manual_review_status = "under_review"  # Example status
    return manual_review_status

def route_to_auto_approve_func(**kwargs):
    # Placeholder for auto approval process
    print("Routing to auto approve")
    auto_approval_status = "approved"  # Example status
    return auto_approval_status

def send_notification_func(**kwargs):
    ti = kwargs['ti']
    manual_review_status = ti.xcom_pull(task_ids='route_to_manual_review')
    auto_approval_status = ti.xcom_pull(task_ids='route_to_auto_approve')
    # Placeholder for notification logic
    print(f"Sending notification. Manual Review: {manual_review_status}, Auto Approval: {auto_approval_status}")
    return "processing_complete_notification"

default_args = {
    'owner': 'airflow',
    'depends_on_past': False,
    'email_on_failure': False,
    'email_on_retry': False,
    'retries': 2,
    'retry_delay': timedelta(minutes=5),
}

with DAG(
    'fraud_detection_triage',
    default_args=default_args,
    description='Fraud Detection Triage Pipeline',
    schedule_interval='@daily',
    start_date=datetime(2024, 1, 1),
    catchup=False,
    tags=['fraud_detection'],
) as dag:

    wait_for_transaction_file = FileSensor(
        task_id='wait_for_transaction_file',
        filepath='transaction_batch.csv',
        mode='poke',
        poke_interval=30,
        timeout=60 * 5,
    )

    analyze_transactions = PythonOperator(
        task_id='analyze_transactions',
        python_callable=analyze_transactions_func,
        retries=2,
        retry_delay=timedelta(minutes=5),
    )

    route_transaction = BranchPythonOperator(
        task_id='route_transaction',
        python_callable=route_transaction_func,
        retries=2,
        retry_delay=timedelta(minutes=5),
    )

    route_to_manual_review = PythonOperator(
        task_id='route_to_manual_review',
        python_callable=route_to_manual_review_func,
        retries=2,
        retry_delay=timedelta(minutes=5),
    )

    route_to_auto_approve = PythonOperator(
        task_id='route_to_auto_approve',
        python_callable=route_to_auto_approve_func,
        retries=2,
        retry_delay=timedelta(minutes=5),
    )

    send_notification = PythonOperator(
        task_id='send_notification',
        python_callable=send_notification_func,
        retries=2,
        retry_delay=timedelta(minutes=5),
    )

    wait_for_transaction_file >> analyze_transactions
    analyze_transactions >> route_transaction
    route_transaction >> [route_to_manual_review, route_to_auto_approve]
    [route_to_manual_review, route_to_auto_approve] >> send_notification