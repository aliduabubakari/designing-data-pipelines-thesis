from airflow import DAG
from airflow.operators.python import PythonOperator, BranchPythonOperator
from airflow.utils.trigger_rule import TriggerRule
from datetime import datetime, timedelta
import logging

default_args = {
    'owner': 'airflow',
    'depends_on_past': False,
    'retries': 2,
    'retry_delay': timedelta(minutes=5),
    'start_date': datetime(2024, 1, 1),
}

def analyze_transactions(**context):
    """
    Analyze the transaction batch and calculate a risk score.
    Reads transaction_batch.csv and computes risk_score.
    """
    logging.info("Analyzing transactions from transaction_batch.csv")
    # Placeholder: read file and compute risk score
    risk_score = 0.75  # Example risk score
    logging.info(f"Computed risk_score: {risk_score}")
    return risk_score

def route_transaction(**context):
    """
    Apply routing logic based on the computed risk score.
    Returns the task_id to branch to based on risk threshold.
    """
    ti = context['ti']
    risk_score = ti.xcom_pull(task_ids='analyze_transactions')
    logging.info(f"Routing transaction with risk_score: {risk_score}")
    
    # Example threshold logic (unknown in spec)
    if risk_score > 0.5:
        return 'route_to_manual_review'
    else:
        return 'route_to_auto_approve'

def route_to_manual_review(**context):
    """
    Send high-risk transactions through the manual-review path.
    Processes transactions marked for manual review.
    """
    logging.info("Routing to manual review")
    # Placeholder: process manual review
    manual_review_status = "manual_review_completed"
    logging.info(f"Manual review status: {manual_review_status}")
    return manual_review_status

def route_to_auto_approve(**context):
    """
    Auto-approve low-risk transactions.
    Processes transactions eligible for auto-approval.
    """
    logging.info("Routing to auto-approve")
    # Placeholder: process auto-approval
    auto_approval_status = "auto_approval_completed"
    logging.info(f"Auto-approval status: {auto_approval_status}")
    return auto_approval_status

def send_notification(**context):
    """
    Send a final processing notification after branch completion.
    Aggregates status from both routes (one may be skipped).
    """
    ti = context['ti']
    
    # Pull status from both branches (one will be None if skipped)
    manual_review_status = ti.xcom_pull(task_ids='route_to_manual_review')
    auto_approval_status = ti.xcom_pull(task_ids='route_to_auto_approve')
    
    # Handle skipped branch
    if manual_review_status is None:
        manual_review_status = "skipped"
    if auto_approval_status is None:
        auto_approval_status = "skipped"
    
    logging.info("Sending processing complete notification")
    logging.info(f"Manual review status: {manual_review_status}")
    logging.info(f"Auto-approval status: {auto_approval_status}")
    
    # Placeholder: send notification (email/log)
    notification_status = "processing_complete_notification_sent"
    logging.info(f"Notification status: {notification_status}")
    return notification_status

with DAG(
    'fraud_detection_triage',
    schedule_interval='@daily',
    catchup=False,
    default_args=default_args,
    tags=['fraud_detection', 'branch_merge'],
) as dag:

    analyze_transactions_task = PythonOperator(
        task_id='analyze_transactions',
        python_callable=analyze_transactions,
        provide_context=True,
    )

    route_transaction_task = BranchPythonOperator(
        task_id='route_transaction',
        python_callable=route_transaction,
        provide_context=True,
    )

    route_to_manual_review_task = PythonOperator(
        task_id='route_to_manual_review',
        python_callable=route_to_manual_review,
        provide_context=True,
    )

    route_to_auto_approve_task = PythonOperator(
        task_id='route_to_auto_approve',
        python_callable=route_to_auto_approve,
        provide_context=True,
    )

    send_notification_task = PythonOperator(
        task_id='send_notification',
        python_callable=send_notification,
        provide_context=True,
        trigger_rule=TriggerRule.ONE_SUCCESS,
    )

    # Define dependencies
    analyze_transactions_task >> route_transaction_task
    route_transaction_task >> [route_to_manual_review_task, route_to_auto_approve_task]
    route_to_manual_review_task >> send_notification_task
    route_to_auto_approve_task >> send_notification_task