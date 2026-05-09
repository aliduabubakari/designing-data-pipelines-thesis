"""
Fraud Detection Triage Pipeline

Pipeline ID: synthetic-generator-v2__synthetic_branch_merge_01_fraud_detection_triage.py
Name: fraud_detection_triage
Purpose: Process a daily transaction batch, compute risk scores, route transactions by risk decision,
         and converge both routes into a final notification step.
"""

from airflow import DAG
from airflow.operators.python import PythonOperator, BranchPythonOperator
from airflow.utils.trigger_rule import TriggerRule
from datetime import datetime, timedelta

# Default arguments for all tasks
default_args = {
    'owner': 'airflow',
    'depends_on_past': False,
    'retries': 2,
    'retry_delay': timedelta(minutes=5),
}

# Risk threshold for routing decision (configurable threshold)
RISK_THRESHOLD = 0.7


def analyze_transactions(**context):
    """
    Analyze the transaction batch and calculate a risk score.
    Input: transaction_batch.csv
    Output: risk_score (pushed to XCom)
    """
    # Simulate reading transaction batch file
    # In production, this would read from the actual file path
    transaction_file = 'transaction_batch.csv'
    
    # Simulate risk score calculation based on transaction analysis
    # In production, this would compute actual risk scores from transaction data
    risk_score = 0.75
    
    # Push risk score to XCom for downstream tasks
    context['ti'].xcom_push(key='risk_score', value=risk_score)
    context['ti'].xcom_push(key='transaction_file', value=transaction_file)
    
    return risk_score


def route_transaction(**context):
    """
    Apply routing logic based on the computed risk score.
    Input: risk_score (from XCom)
    Output: routing_decision (task_id of next task to run)
    """
    # Pull risk score from upstream task
    risk_score = context['ti'].xcom_pull(
        task_ids='analyze_transactions', 
        key='risk_score'
    )
    
    # Apply routing threshold logic
    if risk_score is None:
        risk_score = 0.0
    
    if risk_score >= RISK_THRESHOLD:
        routing_decision = 'high_risk'
        next_task = 'route_to_manual_review'
    else:
        routing_decision = 'low_risk'
        next_task = 'route_to_auto_approve'
    
    # Push routing decision to XCom
    context['ti'].xcom_push(key='routing_decision', value=routing_decision)
    
    return next_task


def route_to_manual_review(**context):
    """
    Send high-risk transactions through the manual-review path.
    Input: routing_decision (from XCom)
    Output: manual_review_status
    """
    routing_decision = context['ti'].xcom_pull(
        task_ids='route_transaction', 
        key='routing_decision'
    )
    transaction_file = context['ti'].xcom_pull(
        task_ids='analyze_transactions', 
        key='transaction_file'
    )
    
    # Simulate manual review processing
    manual_review_status = {
        'status': 'pending_review',
        'transaction_file': transaction_file,
        'routing_decision': routing_decision,
        'review_queue': 'fraud_review_queue'
    }
    
    context['ti'].xcom_push(key='manual_review_status', value=manual_review_status)
    
    return manual_review_status


def route_to_auto_approve(**context):
    """
    Auto-approve low-risk transactions.
    Input: routing_decision (from XCom)
    Output: auto_approval_status
    """
    routing_decision = context['ti'].xcom_pull(
        task_ids='route_transaction', 
        key='routing_decision'
    )
    transaction_file = context['ti'].xcom_pull(
        task_ids='analyze_transactions', 
        key='transaction_file'
    )
    
    # Simulate auto-approval processing
    auto_approval_status = {
        'status': 'approved',
        'transaction_file': transaction_file,
        'routing_decision': routing_decision,
        'approval_timestamp': datetime.now().isoformat()
    }
    
    context['ti'].xcom_push(key='auto_approval_status', value=auto_approval_status)
    
    return auto_approval_status


def send_notification(**context):
    """
    Send a final processing notification after branch completion.
    Input: manual_review_status, auto_approval_status (from XCom)
    Output: processing_complete_notification
    """
    # Pull status from whichever branch was executed
    manual_review_status = context['ti'].xcom_pull(
        task_ids='route_to_manual_review',
        key='manual_review_status'
    )
    auto_approval_status = context['ti'].xcom_pull(
        task_ids='route_to_auto_approve',
        key='auto_approval_status'
    )
    
    # Determine which path was taken
    if manual_review_status:
        status_info = manual_review_status
        path_taken = 'manual_review'
    elif auto_approval_status:
        status_info = auto_approval_status
        path_taken = 'auto_approval'
    else:
        status_info = {'status': 'unknown'}
        path_taken = 'unknown'
    
    # Create processing complete notification
    notification = {
        'status': 'processing_complete',
        'path_taken': path_taken,
        'details': status_info,
        'notification_timestamp': datetime.now().isoformat()
    }
    
    context['ti'].xcom_push(
        key='processing_complete_notification', 
        value=notification
    )
    
    # Log notification (in production, this would send email/Slack/etc.)
    print(f"Processing complete notification: {notification}")
    
    return notification


# Define the DAG
with DAG(
    dag_id='fraud_detection_triage',
    default_args=default_args,
    schedule_interval='@daily',
    start_date=datetime(2024, 1, 1),
    catchup=False,
    description='Process a daily transaction batch, compute risk scores, route transactions '
               'by risk decision, and converge both routes into a final notification step.',
    tags=['fraud_detection', 'branch_merge', 'batch'],
) as dag:
    
    # Task 1: Analyze transactions
    analyze_task = PythonOperator(
        task_id='analyze_transactions',
        python_callable=analyze_transactions,
    )
    
    # Task 2: Route transaction (branching point)
    route_task = BranchPythonOperator(
        task_id='route_transaction',
        python_callable=route_transaction,
    )
    
    # Task 3: Manual review path (high-risk branch)
    manual_review_task = PythonOperator(
        task_id='route_to_manual_review',
        python_callable=route_to_manual_review,
    )
    
    # Task 4: Auto-approve path (low-risk branch)
    auto_approve_task = PythonOperator(
        task_id='route_to_auto_approve',
        python_callable=route_to_auto_approve,
    )
    
    # Task 5: Send notification (merge point)
    # Uses NONE_FAILED_MIN_ONE_SUCCESS to run after whichever branch executes
    notification_task = PythonOperator(
        task_id='send_notification',
        python_callable=send_notification,
        trigger_rule=TriggerRule.NONE_FAILED_MIN_ONE_SUCCESS,
    )
    
    # Define task dependencies
    # analyze_transactions -> route_transaction -> [route_to_manual_review OR route_to_auto_approve] -> send_notification
    analyze_task >> route_task >> [manual_review_task, auto_approve_task] >> notification_task