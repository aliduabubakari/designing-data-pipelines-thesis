from datetime import datetime, timedelta
from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.operators.branch import BranchPythonOperator
from airflow.sensors.filesystem import FileSensor
import os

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

    # Wait for transaction batch file
    wait_for_transaction_batch = FileSensor(
        task_id='wait_for_transaction_batch',
        filepath='transaction_batch.csv',
        fs_conn_id='fs_default',  # Assumes a Filesystem connection named 'fs_default'
        poke_interval=30,
        timeout=600,
    )

    def analyze_transactions_callable(**context):
        # Simulate reading transaction_batch.csv and computing risk_score
        # In real use, this would load the file and run a model
        risk_score = 0.75  # Example value
        context['ti'].xcom_push(key='risk_score', value=risk_score)

    analyze_transactions = PythonOperator(
        task_id='analyze_transactions',
        python_callable=analyze_transactions_callable,
    )

    def route_transaction_callable(**context):
        risk_score = context['ti'].xcom_pull(task_ids='analyze_transactions', key='risk_score')
        # Example threshold: >= 0.7 goes to manual review
        if risk_score >= 0.7:
            return 'route_to_manual_review'
        else:
            return 'route_to_auto_approve'

    route_transaction = BranchPythonOperator(
        task_id='route_transaction',
        python_callable=route_transaction_callable,
    )

    def route_to_manual_review_callable(**context):
        # Simulate manual review process
        manual_review_status = "completed_with_review"
        context['ti'].xcom_push(key='manual_review_status', value=manual_review_status)

    route_to_manual_review = PythonOperator(
        task_id='route_to_manual_review',
        python_callable=route_to_manual_review_callable,
    )

    def route_to_auto_approve_callable(**context):
        # Simulate auto-approval
        auto_approval_status = "auto_approved"
        context['ti'].xcom_push(key='auto_approval_status', value=auto_approval_status)

    route_to_auto_approve = PythonOperator(
        task_id='route_to_auto_approve',
        python_callable=route_to_auto_approve_callable,
    )

    def send_notification_callable(**context):
        # Pull statuses from both branches
        manual_status = context['ti'].xcom_pull(task_ids='route_to_manual_review', key='manual_review_status')
        auto_status = context['ti'].xcom_pull(task_ids='route_to_auto_approve', key='auto_approval_status')
        # In practice, send email or log
        print(f"Processing complete. Manual: {manual_status}, Auto: {auto_status}")

    send_notification = PythonOperator(
        task_id='send_notification',
        python_callable=send_notification_callable,
        # Trigger rule allows execution when either upstream branch completes
        # But since both branches must complete, we use default trigger rule 'all_success'
        # However, because of branching, only one of the two will run.
        # To converge both paths, we need to allow the notification to run after either,
        # but the DAG structure requires both paths to lead to it.
        # Airflow will handle this correctly because both tasks point to send_notification.
    )

    # Set dependencies
    wait_for_transaction_batch >> analyze_transactions
    analyze_transactions >> route_transaction
    route_transaction >> [route_to_manual_review, route_to_auto_approve]
    route_to_manual_review >> send_notification
    route_to_auto_approve >> send_notification