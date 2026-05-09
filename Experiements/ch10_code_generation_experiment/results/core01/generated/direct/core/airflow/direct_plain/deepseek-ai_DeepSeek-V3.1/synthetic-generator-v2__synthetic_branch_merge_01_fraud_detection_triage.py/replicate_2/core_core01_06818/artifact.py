from datetime import datetime
from airflow import DAG
from airflow.operators.python import PythonOperator, BranchPythonOperator
from airflow.sensors.filesystem import FileSensor

def analyze_transactions_func(**kwargs):
    # Placeholder: Read transaction_batch.csv and compute risk score
    print("Analyzing transactions and computing risk score")
    risk_score = 0.75  # Example computed value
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
    print("Routing to manual review")
    return "manual_review_completed"

def route_to_auto_approve_func(**kwargs):
    print("Routing to auto approval")
    return "auto_approval_completed"

def send_notification_func(**kwargs):
    ti = kwargs['ti']
    manual_status = ti.xcom_pull(task_ids='route_to_manual_review')
    auto_status = ti.xcom_pull(task_ids='route_to_auto_approve')
    print(f"Notification sent. Manual: {manual_status}, Auto: {auto_status}")
    return "processing_complete_notification"

default_args = {
    'retries': 2,
    'retry_delay': datetime.timedelta(minutes=5),
    'start_date': datetime(2024, 1, 1)
}

with DAG(
    dag_id='fraud_detection_triage',
    schedule_interval='@daily',
    catchup=False,
    default_args=default_args
) as dag:

    wait_for_transaction_file = FileSensor(
        task_id='wait_for_transaction_file',
        filepath='transaction_batch.csv',
        mode='poke',
        timeout=300,
        poke_interval=30
    )

    analyze_transactions = PythonOperator(
        task_id='analyze_transactions',
        python_callable=analyze_transactions_func,
        retries=2,
        retry_delay=datetime.timedelta(minutes=5)
    )

    route_transaction = BranchPythonOperator(
        task_id='route_transaction',
        python_callable=route_transaction_func,
        retries=2,
        retry_delay=datetime.timedelta(minutes=5)
    )

    route_to_manual_review = PythonOperator(
        task_id='route_to_manual_review',
        python_callable=route_to_manual_review_func,
        retries=2,
        retry_delay=datetime.timedelta(minutes=5)
    )

    route_to_auto_approve = PythonOperator(
        task_id='route_to_auto_approve',
        python_callable=route_to_auto_approve_func,
        retries=2,
        retry_delay=datetime.timedelta(minutes=5)
    )

    send_notification = PythonOperator(
        task_id='send_notification',
        python_callable=send_notification_func,
        retries=2,
        retry_delay=datetime.timedelta(minutes=5),
        trigger_rule='none_failed'
    )

    wait_for_transaction_file >> analyze_transactions
    analyze_transactions >> route_transaction
    route_transaction >> [route_to_manual_review, route_to_auto_approve]
    [route_to_manual_review, route_to_auto_approve] >> send_notification