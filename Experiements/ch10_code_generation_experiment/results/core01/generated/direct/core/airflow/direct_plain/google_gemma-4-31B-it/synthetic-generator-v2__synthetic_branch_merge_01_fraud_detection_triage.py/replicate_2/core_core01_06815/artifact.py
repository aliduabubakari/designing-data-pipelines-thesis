from datetime import datetime, timedelta
import logging

from airflow import DAG
from airflow.operators.python import PythonOperator, BranchPythonOperator
from airflow.utils.trigger_rule import TriggerRule

# Default arguments as per pipeline description
default_args = {
    'owner': 'airflow',
    'depends_on_past': False,
    'start_date': datetime(2024, 1, 1),
    'email_on_failure': False,
    'email_on_retry': False,
    'retries': 2,
    'retry_delay': timedelta(minutes=5),
}

def analyze_transactions(**kwargs):
    """
    Analyze the transaction batch and calculate a risk score.
    Input: transaction_batch.csv
    Output: risk_score
    """
    logging.info("Analyzing transaction_batch.csv...")
    # Mock logic for risk score calculation
    risk_score = 75  # Example score
    logging.info(f"Computed risk_score: {risk_score}")
    kwargs['ti'].xcom_push(key='risk_score', value=risk_score)
    return risk_score

def route_transaction(**kwargs):
    """
    Apply routing logic based on the computed risk score.
    Input: risk_score
    Output: routing_decision (task_id)
    """
    ti = kwargs['ti']
    risk_score = ti.xcom_pull(task_ids='analyze_transactions', key='risk_score')
    
    # Threshold logic: if score > 50, manual review, else auto approve
    threshold = 50
    if risk_score > threshold:
        logging.info(f"Risk score {risk_score} exceeds threshold {threshold}. Routing to manual review.")
        return 'route_to_manual_review'
    else:
        logging.info(f"Risk score {risk_score} is below threshold {threshold}. Routing to auto approve.")
        return 'route_to_auto_approve'

def route_to_manual_review(**kwargs):
    """
    Send high-risk transactions through the manual-review path.
    Output: manual_review_status
    """
    logging.info("Processing high-risk transactions via manual review...")
    status = "MANUAL_REVIEW_COMPLETED"
    kwargs['ti'].xcom_push(key='manual_review_status', value=status)
    return status

def route_to_auto_approve(**kwargs):
    """
    Auto-approve low-risk transactions.
    Output: auto_approval_status
    """
    logging.info("Processing low-risk transactions via auto-approval...")
    status = "AUTO_APPROVAL_COMPLETED"
    kwargs['ti'].xcom_push(key='auto_approval_status', value=status)
    return status

def send_notification(**kwargs):
    """
    Send a final processing notification after branch completion.
    Inputs: manual_review_status, auto_approval_status
    """
    ti = kwargs['ti']
    manual_status = ti.xcom_pull(task_ids='route_to_manual_review', key='manual_review_status')
    auto_status = ti.xcom_pull(task_ids='route_to_auto_approve', key='auto_approval_status')
    
    logging.info(f"Final Notification: Processing complete. Manual Status: {manual_status}, Auto Status: {auto_status}")
    return "processing_complete_notification"

with DAG(
    dag_id='synthetic-generator-v2__synthetic_branch_merge_01_fraud_detection_triage',
    name='fraud_detection_triage',
    schedule_interval='@daily',
    catchup=False,
    default_args=default_args,
    tags=['fraud_detection', 'branch_merge'],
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
        # TriggerRule.NONE_FAILED_MIN_ONE_SUCCESS ensures the merge happens 
        # regardless of which branch was taken, as long as the chosen path succeeded.
        trigger_rule=TriggerRule.NONE_FAILED_MIN_ONE_SUCCESS,
    )

    # Topology: analyze_transactions -> route_transaction -> [manual_review | auto_approve] -> send_notification
    analyze_transactions_task >> route_transaction_task
    route_transaction_task >> [route_to_manual_review_task, route_to_auto_approve_task]
    route_to_manual_review_task >> send_notification_task
    route_to_auto_approve_task >> send_notification_task