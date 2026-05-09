from datetime import datetime, timedelta
from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.operators.branch import BranchPythonOperator
from airflow.sensors.filesystem import FileSensor

# Default arguments
default_args = {
    'owner': 'fraud_detection_team',
    'depends_on_past': False,
    'email_on_failure': False,
    'email_on_retry': False,
    'retries': 2,
    'retry_delay': timedelta(minutes=5),
    'start_date': datetime(2024, 1, 1),
}

# DAG definition
with DAG(
    'fraud_detection_triage',
    default_args=default_args,
    description='Fraud Detection Triage Pipeline',
    schedule_interval='@daily',
    catchup=False,
    tags=['fraud_detection', 'branch_merge'],
) as dag:

    # Step 1: Wait for transaction batch file
    wait_for_transaction_batch = FileSensor(
        task_id='wait_for_transaction_batch',
        filepath='transaction_batch.csv',
        poke_interval=60,
        timeout=600,
    )

    # Step 2: Analyze transactions and compute risk score
    def analyze_transactions_callable(**context):
        # Simulate reading file and computing risk score
        # In real use, this would parse transaction_batch.csv
        risk_score = 0.75  # example value
        context['ti'].xcom_push(key='risk_score', value=risk_score)

    analyze_transactions = PythonOperator(
        task_id='analyze_transactions',
        python_callable=analyze_transactions_callable,
    )

    # Step 3: Route transaction based on risk score
    def route_transaction_callable(**context):
        risk_score = context['ti'].xcom_pull(task_ids='analyze_transactions', key='risk_score')
        # Assume threshold of 0.7 for branching
        if risk_score > 0.7:
            return 'route_to_manual_review'
        else:
            return 'route_to_auto_approve'

    route_transaction = BranchPythonOperator(
        task_id='route_transaction',
        python_callable=route_transaction_callable,
    )

    # Step 4a: Manual review path
    def route_to_manual_review_callable(**context):
        # Simulate manual review processing
        context['ti'].xcom_push(key='manual_review_status', value='completed')

    route_to_manual_review = PythonOperator(
        task_id='route_to_manual_review',
        python_callable=route_to_manual_review_callable,
    )

    # Step 4b: Auto approve path
    def route_to_auto_approve_callable(**context):
        # Simulate auto approval
        context['ti'].xcom_push(key='auto_approval_status', value='approved')

    route_to_auto_approve = PythonOperator(
        task_id='route_to_auto_approve',
        python_callable=route_to_auto_approve_callable,
    )

    # Step 5: Send final notification after both branches
    def send_notification_callable(**context):
        manual_status = context['ti'].xcom_pull(task_ids='route_to_manual_review', key='manual_review_status')
        auto_status = context['ti'].xcom_pull(task_ids='route_to_auto_approve', key='auto_approval_status')
        # In real use, send email or log notification
        print(f"Processing complete. Manual: {manual_status}, Auto: {auto_status}")

    send_notification = PythonOperator(
        task_id='send_notification',
        python_callable=send_notification_callable,
        trigger_rule='none_failed_min_one_success',  # Allow either branch to succeed
    )

    # Set dependencies
    wait_for_transaction_batch >> analyze_transactions >> route_transaction
    route_transaction >> [route_to_manual_review, route_to_auto_approve]
    route_to_manual_review >> send_notification
    route_to_auto_approve >> send_notification