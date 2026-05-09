from __future__ import annotations

import pendulum
from airflow.models.dag import DAG
from airflow.operators.python import PythonOperator, BranchPythonOperator
from airflow.utils.trigger_rule import TriggerRule

# Default arguments for the DAG
default_args = {
    "owner": "airflow",
    "retries": 2,
    "retry_delay": pendulum.duration(minutes=5),
}


def analyze_transactions_callable():
    """
    Analyze the transaction batch and calculate a risk score.
    In a real implementation, this would read transaction_batch.csv
    and compute risk scores for each transaction.
    """
    # Simulate risk score calculation
    # In production, this would read from transaction_batch.csv
    risk_score = 0.75  # Example risk score (0.0 to 1.0)
    
    # Push risk score to XCom for downstream tasks
    return {"risk_score": risk_score}


def route_transaction_callable(**kwargs):
    """
    Apply routing logic based on the computed risk score.
    Returns the next task to execute based on risk threshold.
    """
    ti = kwargs["ti"]
    # Pull risk score from previous task
    risk_data = ti.xcom_pull(task_ids="analyze_transactions")
    risk_score = risk_data["risk_score"]
    
    # Define risk threshold (default: 0.5 for high/low risk split)
    risk_threshold = 0.5
    
    # Store routing decision in XCom
    routing_decision = {
        "risk_score": risk_score,
        "threshold": risk_threshold,
        "is_high_risk": risk_score >= risk_threshold
    }
    
    # Return the next task based on risk score
    if risk_score >= risk_threshold:
        return "route_to_manual_review"
    else:
        return "route_to_auto_approve"


def route_to_manual_review_callable(**kwargs):
    """
    Send high-risk transactions through the manual-review path.
    """
    ti = kwargs["ti"]
    # Pull routing decision
    routing_data = ti.xcom_pull(task_ids="route_transaction")
    
    # Simulate manual review process
    manual_review_status = {
        "status": "queued_for_review",
        "risk_score": routing_data["risk_score"],
        "reviewer_assigned": False
    }
    
    return manual_review_status


def route_to_auto_approve_callable(**kwargs):
    """
    Auto-approve low-risk transactions.
    """
    ti = kwargs["ti"]
    # Pull routing decision
    routing_data = ti.xcom_pull(task_ids="route_transaction")
    
    # Simulate auto-approval process
    auto_approval_status = {
        "status": "auto_approved",
        "risk_score": routing_data["risk_score"],
        "approval_timestamp": pendulum.now().isoformat()
    }
    
    return auto_approval_status


def send_notification_callable(**kwargs):
    """
    Send a final processing notification after branch completion.
    """
    ti = kwargs["ti"]
    
    # Pull status from both branches
    manual_review_data = ti.xcom_pull(task_ids="route_to_manual_review")
    auto_approval_data = ti.xcom_pull(task_ids="route_to_auto_approve")
    
    # Determine which path was taken
    if manual_review_data:
        processing_result = manual_review_data
        path_taken = "manual_review"
    elif auto_approval_data:
        processing_result = auto_approval_data
        path_taken = "auto_approval"
    else:
        processing_result = {"status": "unknown"}
        path_taken = "unknown"
    
    # Create notification payload
    notification = {
        "processing_complete": True,
        "path_taken": path_taken,
        "result": processing_result,
        "timestamp": pendulum.now().isoformat()
    }
    
    # In production, this would send an actual notification
    print(f"Processing complete notification: {notification}")
    
    return notification


with DAG(
    dag_id="synthetic-generator-v2__synthetic_branch_merge_01_fraud_detection_triage",
    dag_display_name="fraud_detection_triage",
    start_date=pendulum.datetime(2024, 1, 1, tz="UTC"),
    schedule_interval="@daily",
    catchup=False,
    default_args=default_args,
    tags=["fraud_detection", "branch_merge", "batch"],
    description="Process a daily transaction batch, compute risk scores, route transactions by risk decision, and converge both routes into a final notification step.",
) as dag:
    
    # Task 1: Analyze transactions and calculate risk score
    analyze_transactions = PythonOperator(
        task_id="analyze_transactions",
        python_callable=analyze_transactions_callable,
    )
    
    # Task 2: Route transaction based on risk score (branching point)
    route_transaction = BranchPythonOperator(
        task_id="route_transaction",
        python_callable=route_transaction_callable,
    )
    
    # Task 3a: Manual review path for high-risk transactions
    route_to_manual_review = PythonOperator(
        task_id="route_to_manual_review",
        python_callable=route_to_manual_review_callable,
    )
    
    # Task 3b: Auto-approval path for low-risk transactions
    route_to_auto_approve = PythonOperator(
        task_id="route_to_auto_approve",
        python_callable=route_to_auto_approve_callable,
    )
    
    # Task 4: Final notification after both routes complete (merge point)
    send_notification = PythonOperator(
        task_id="send_notification",
        python_callable=send_notification_callable,
        trigger_rule=TriggerRule.NONE_FAILED_MIN_ONE_SUCCESS,  # Wait for at least one branch to complete
    )
    
    # Define dependencies
    analyze_transactions >> route_transaction
    route_transaction >> [route_to_manual_review, route_to_auto_approve]
    [route_to_manual_review, route_to_auto_approve] >> send_notification