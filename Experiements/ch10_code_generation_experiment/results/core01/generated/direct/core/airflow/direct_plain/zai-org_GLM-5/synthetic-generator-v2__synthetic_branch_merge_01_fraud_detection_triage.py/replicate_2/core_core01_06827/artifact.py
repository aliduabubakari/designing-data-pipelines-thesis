"""
Fraud Detection Triage Pipeline

This DAG processes a daily transaction batch, computes risk scores,
routes transactions by risk decision, and sends a final notification.
"""

from datetime import datetime, timedelta

from airflow import DAG
from airflow.operators.python import PythonOperator, BranchPythonOperator
from airflow.utils.trigger_rule import TriggerRule

default_args = {
    'owner': 'airflow',
    'depends_on_past': False,
    'retries': 2,
    'retry_delay': timedelta(minutes=5),
}


def analyze_transactions(**context):
    """
    Analyze the transaction batch and calculate a risk score.
    Reads from transaction_batch.csv and outputs risk_score.
    """
    # In production, read transaction_batch.csv from filesystem
    # For this implementation, compute a mock risk score
    # File path would typically be: /data/transaction_batch.csv
    risk_score = 75  # Mock value - would be computed from actual transaction data
    context['ti'].xcom_push(key='risk_score', value=risk_score)
    return risk_score


def route_transaction(**context):
    """
    Apply routing logic based on the computed risk score.
    Returns the task_id of the next task to execute.
    """
    ti = context['ti']
    risk_score = ti.xcom_pull(task_ids='analyze_transactions', key='risk_score')

    # Risk threshold: 50 (configurable based on business rules)
    # High risk (>50) -> manual review
    # Low risk (<=50) -> auto approve
    RISK_THRESHOLD = 50

    if risk_score > RISK_THRESHOLD:
        routing_decision = 'manual_review'
        ti.xcom_push(key='routing_decision', value=routing_decision)
        return 'route_to_manual_review'
    else:
        routing_decision = 'auto_approve'
        ti.xcom_push(key='routing_decision', value=routing_decision)
        return 'route_to_auto_approve'


def route_to_manual_review(**context):
    """
    Send high-risk transactions through the manual-review path.
    """
    ti = context['ti']
    routing_decision = ti.xcom_pull(task_ids='route_transaction', key='routing_decision')

    # Process manual review workflow for high-risk transactions
    manual_review_status = 'completed'
    ti.xcom_push(key='manual_review_status', value=manual_review_status)
    return manual_review_status


def route_to_auto_approve(**context):
    """
    Auto-approve low-risk transactions.
    """
    ti = context['ti']
    routing_decision = ti.xcom_pull(task_ids='route_transaction', key='routing_decision')

    # Process auto-approval workflow for low-risk transactions
    auto_approval_status = 'approved'
    ti.xcom_push(key='auto_approval_status', value=auto_approval_status)
    return auto_approval_status


def send_notification(**context):
    """
    Send a final processing notification after branch completion.
    """
    ti = context['ti']

    # Pull status from whichever branch was executed
    # Note: Only one of these will have a value due to branching
    manual_review_status = ti.xcom_pull(
        task_ids='route_to_manual_review',
        key='manual_review_status'
    )
    auto_approval_status = ti.xcom_pull(
        task_ids='route_to_auto_approve',
        key='auto_approval_status'
    )

    # Determine which path was taken and compose notification
    if manual_review_status:
        notification = f"Processing complete via manual review. Status: {manual_review_status}"
    else:
        notification = f"Processing complete via auto-approval. Status: {auto_approval_status}"

    ti.xcom_push(key='processing_complete_notification', value=notification)
    print(notification)
    return notification


with DAG(
    dag_id='fraud_detection_triage',
    default_args=default_args,
    description='Process a daily transaction batch, compute risk scores, route transactions by risk decision',
    schedule_interval='@daily',
    start_date=datetime(2024, 1, 1),
    catchup=False,
) as dag:

    analyze_transactions_task = PythonOperator(
        task_id='analyze_transactions',
        python_callable=analyze_transactions,
    )

    route_transaction_task = BranchPythonOperator(
        task_id='route_transaction',
        python_callable=route_transaction,
    )

    route_to_manual_review_task = PythonOperator(
        task_id='route_to_manual_review',
        python_callable=route_to_manual_review,
    )

    route_to_auto_approve_task = PythonOperator(
        task_id='route_to_auto_approve',
        python_callable=route_to_auto_approve,
    )

    send_notification_task = PythonOperator(
        task_id='send_notification',
        python_callable=send_notification,
        trigger_rule=TriggerRule.ONE_SUCCESS,
    )

    # Define task dependencies
    # analyze_transactions -> route_transaction (branch decision)
    # route_transaction -> route_to_manual_review OR route_to_auto_approve
    # both branches converge to send_notification
    analyze_transactions_task >> route_transaction_task
    route_transaction_task >> [route_to_manual_review_task, route_to_auto_approve_task]
    [route_to_manual_review_task, route_to_auto_approve_task] >> send_notification_task