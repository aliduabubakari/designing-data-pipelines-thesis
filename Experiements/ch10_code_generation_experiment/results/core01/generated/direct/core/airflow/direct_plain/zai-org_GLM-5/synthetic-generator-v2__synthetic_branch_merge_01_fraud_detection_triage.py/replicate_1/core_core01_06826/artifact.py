"""
Fraud Detection Triage Pipeline

Pipeline ID: synthetic-generator-v2__synthetic_branch_merge_01_fraud_detection_triage.py
Purpose: Process a daily transaction batch, compute risk scores, route transactions
         by risk decision, and converge both routes into a final notification step.
Topology: branch_merge pattern
"""

from datetime import datetime, timedelta
from airflow import DAG
from airflow.operators.python import PythonOperator, BranchPythonOperator
from airflow.utils.trigger_rule import TriggerRule

# Default arguments for all tasks
default_args = {
    'owner': 'airflow',
    'retries': 2,
    'retry_delay': timedelta(minutes=5),
}

# Risk threshold for routing decision (configurable)
RISK_THRESHOLD = 0.5


def analyze_transactions(**context):
    """
    Analyze the transaction batch and calculate a risk score.
    
    Inputs: transaction_batch.csv
    Outputs: risk_score
    """
    # In production, this would read transaction_batch.csv from filesystem
    # and compute risk score based on fraud detection algorithms
    # Placeholder implementation for demonstration
    import random
    
    # Simulate risk score calculation (0.0 to 1.0)
    # In production, this would be computed from actual transaction data
    risk_score = round(random.uniform(0.1, 0.9), 2)
    
    # Push risk score to XCom for downstream tasks
    context['ti'].xcom_push(key='risk_score', value=risk_score)
    
    print(f"Analyzed transaction batch. Computed risk score: {risk_score}")
    return risk_score


def route_transaction(**context):
    """
    Apply routing logic based on the computed risk score.
    
    Inputs: risk_score
    Outputs: routing_decision
    Returns: task_id of the next branch to execute
    """
    ti = context['ti']
    
    # Pull risk score from upstream task
    risk_score = ti.xcom_pull(task_ids='analyze_transactions', key='risk_score')
    
    if risk_score is None:
        # Default fallback if XCom is missing
        risk_score = 0.5
    
    # Apply routing threshold logic
    # High risk (> threshold) -> manual review
    # Low risk (<= threshold) -> auto approve
    if risk_score > RISK_THRESHOLD:
        routing_decision = 'manual_review'
        next_task = 'route_to_manual_review'
    else:
        routing_decision = 'auto_approve'
        next_task = 'route_to_auto_approve'
    
    # Push routing decision to XCom
    ti.xcom_push(key='routing_decision', value=routing_decision)
    
    print(f"Risk score: {risk_score}, Threshold: {RISK_THRESHOLD}")
    print(f"Routing decision: {routing_decision} -> {next_task}")
    
    return next_task


def route_to_manual_review(**context):
    """
    Send high-risk transactions through the manual-review path.
    
    Inputs: routing_decision
    Outputs: manual_review_status
    """
    ti = context['ti']
    
    # Pull routing decision from upstream
    routing_decision = ti.xcom_pull(task_ids='route_transaction', key='routing_decision')
    
    # Process manual review workflow
    # In production, this would integrate with a manual review system
    manual_review_status = {
        'status': 'queued_for_review',
        'decision': routing_decision,
        'review_priority': 'high',
        'timestamp': datetime.now().isoformat()
    }
    
    # Push status to XCom
    ti.xcom_push(key='manual_review_status', value=manual_review_status)
    
    print(f"Transaction routed to manual review. Status: {manual_review_status}")
    return manual_review_status


def route_to_auto_approve(**context):
    """
    Auto-approve low-risk transactions.
    
    Inputs: routing_decision
    Outputs: auto_approval_status
    """
    ti = context['ti']
    
    # Pull routing decision from upstream
    routing_decision = ti.xcom_pull(task_ids='route_transaction', key='routing_decision')
    
    # Process auto-approval workflow
    # In production, this would integrate with an approval system
    auto_approval_status = {
        'status': 'approved',
        'decision': routing_decision,
        'approval_type': 'automatic',
        'timestamp': datetime.now().isoformat()
    }
    
    # Push status to XCom
    ti.xcom_push(key='auto_approval_status', value=auto_approval_status)
    
    print(f"Transaction auto-approved. Status: {auto_approval_status}")
    return auto_approval_status


def send_notification(**context):
    """
    Send a final processing notification after branch completion.
    
    Inputs: manual_review_status, auto_approval_status
    Outputs: processing_complete_notification
    """
    ti = context['ti']
    
    # Pull status from both branches (one will be None depending on routing)
    manual_review_status = ti.xcom_pull(
        task_ids='route_to_manual_review',
        key='manual_review_status'
    )
    auto_approval_status = ti.xcom_pull(
        task_ids='route_to_auto_approve',
        key='auto_approval_status'
    )
    
    # Determine which path was taken and construct notification
    if manual_review_status is not None:
        notification_content = {
            'notification_type': 'manual_review_required',
            'status': manual_review_status,
            'message': 'Transaction batch processed. Manual review required.'
        }
    else:
        notification_content = {
            'notification_type': 'auto_approved',
            'status': auto_approval_status,
            'message': 'Transaction batch processed. Auto-approved.'
        }
    
    # Push final notification
    ti.xcom_push(key='processing_complete_notification', value=notification_content)
    
    # In production, this would send email/Slack/PagerDuty notification
    print(f"Processing complete notification: {notification_content}")
    
    return notification_content


# Define the DAG
with DAG(
    dag_id='fraud_detection_triage',
    default_args=default_args,
    schedule_interval='@daily',
    catchup=False,
    start_date=datetime(2024, 1, 1),
    description='Fraud Detection Triage Pipeline - Process daily transaction batch with risk-based routing',
    tags=['fraud_detection', 'branch_merge', 'batch'],
) as dag:
    
    # Task 1: Analyze transactions (entry point)
    analyze_transactions_task = PythonOperator(
        task_id='analyze_transactions',
        python_callable=analyze_transactions,
    )
    
    # Task 2: Route transaction (branching decision)
    route_transaction_task = BranchPythonOperator(
        task_id='route_transaction',
        python_callable=route_transaction,
    )
    
    # Task 3a: Manual review branch
    route_to_manual_review_task = PythonOperator(
        task_id='route_to_manual_review',
        python_callable=route_to_manual_review,
    )
    
    # Task 3b: Auto-approve branch
    route_to_auto_approve_task = PythonOperator(
        task_id='route_to_auto_approve',
        python_callable=route_to_auto_approve,
    )
    
    # Task 4: Send notification (merge point)
    # Uses ONE_SUCCESS trigger rule to run after either branch completes
    send_notification_task = PythonOperator(
        task_id='send_notification',
        python_callable=send_notification,
        trigger_rule=TriggerRule.ONE_SUCCESS,
    )
    
    # Define task dependencies
    # analyze_transactions -> route_transaction -> [route_to_manual_review | route_to_auto_approve] -> send_notification
    analyze_transactions_task >> route_transaction_task >> [
        route_to_manual_review_task,
        route_to_auto_approve_task
    ] >> send_notification_task