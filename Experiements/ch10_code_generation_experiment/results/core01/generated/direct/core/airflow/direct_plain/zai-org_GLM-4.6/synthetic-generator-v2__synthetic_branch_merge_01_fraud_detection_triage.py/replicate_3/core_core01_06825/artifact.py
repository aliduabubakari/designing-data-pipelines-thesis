from __future__ import annotations

import pendulum
from datetime import timedelta

from airflow.models.dag import DAG
from airflow.operators.python import PythonOperator, BranchPythonOperator
from airflow.utils.trigger_rule import TriggerRule

# Default arguments for the DAG
default_args = {
    "owner": "airflow",
    "depends_on_past": False,
    "retries": 2,
    "retry_delay": timedelta(minutes=5),
    "email_on_failure": False,
    "email_on_retry": False,
}


def analyze_transactions():
    """Analyze the transaction batch and calculate a risk score."""
    # Simulate reading transaction batch file
    # In real implementation, this would read transaction_batch.csv
    # and compute risk scores for each transaction
    import random
    
    # Simulate risk score calculation (0-100 scale)
    risk_score = random.uniform(0, 100)
    print(f"Computed risk score: {risk_score}")
    
    # Push risk score to XCom for downstream tasks
    return {"risk_score": risk_score}


def route_transaction(**context):
    """Apply routing logic based on the computed risk score."""
    # Pull risk score from previous task
    ti = context["ti"]
    risk_data = ti.xcom_pull(task_ids="analyze_transactions")
    risk_score = risk_data["risk_score"]
    
    print(f"Routing decision for risk score: {risk_score}")
    
    # Default threshold for routing (can be configured)
    RISK_THRESHOLD = 70.0
    
    if risk_score >= RISK_THRESHOLD:
        print("High risk detected - routing to manual review")
        return "route_to_manual_review"
    else:
        print("Low risk detected - routing to auto approval")
        return "route_to_auto_approve"


def route_to_manual_review(**context):
    """Send high-risk transactions through the manual-review path."""
    # Pull routing decision
    ti = context["ti"]
    risk_data = ti.xcom_pull(task_ids="analyze_transactions")
    
    print(f"Processing manual review for risk score: {risk_data['risk_score']}")
    
    # Simulate manual review processing
    manual_review_status = {
        "status": "queued_for_review",
        "risk_score": risk_data["risk_score"],
        "reviewer_assigned": "fraud_team"
    }
    
    print(f"Manual review status: {manual_review_status}")
    return manual_review_status


def route_to_auto_approve(**context):
    """Auto-approve low-risk transactions."""
    # Pull routing decision
    ti = context["ti"]
    risk_data = ti.xcom_pull(task_ids="analyze_transactions")
    
    print(f"Auto-approving transactions with risk score: {risk_data['risk_score']}")
    
    # Simulate auto-approval processing
    auto_approval_status = {
        "status": "auto_approved",
        "risk_score": risk_data["risk_score"],
        "approval_timestamp": pendulum.now().isoformat()
    }
    
    print(f"Auto approval status: {auto_approval_status}")
    return auto_approval_status


def send_notification(**context):
    """Send a final processing notification after branch completion."""
    # Pull results from both branches
    ti = context["ti"]
    
    # Try to pull from manual review branch
    manual_review_status = ti.xcom_pull(task_ids="route_to_manual_review")
    
    # Try to pull from auto approval branch
    auto_approval_status = ti.xcom_pull(task_ids="route_to_auto_approve")
    
    # Determine which path was taken
    if manual_review_status:
        print(f"Manual review completed: {manual_review_status}")
        notification_msg = f"Processing complete - Manual review initiated for high-risk transactions"
    elif auto_approval_status:
        print(f"Auto approval completed: {auto_approval_status}")
        notification_msg = f"Processing complete - Transactions auto-approved"
    else:
        notification_msg = "Processing complete - Status unknown"
    
    # Send notification (simulated)
    notification = {
        "message": notification_msg,
        "timestamp": pendulum.now().isoformat(),
        "pipeline": "fraud_detection_triage"
    }
    
    print(f"Sending notification: {notification}")
    return notification


with DAG(
    dag_id="synthetic_generator_v2__synthetic_branch_merge_01_fraud_detection_triage",
    dag_display_name="fraud_detection_triage",
    start_date=pendulum.datetime(2024, 1, 1, tz="UTC"),
    schedule_interval="@daily",
    catchup=False,
    default_args=default_args,
    tags=["fraud_detection", "branch_merge", "batch"],
    description="Process a daily transaction batch, compute risk scores, route transactions by risk decision, and converge both routes into a final notification step.",
) as dag:
    
    # Task 1: Analyze transactions and compute risk scores
    analyze_transactions_task = PythonOperator(
        task_id="analyze_transactions",
        python_callable=analyze_transactions,
    )
    
    # Task 2: Route transactions based on risk score (branching point)
    route_transaction_task = BranchPythonOperator(
        task_id="route_transaction",
        python_callable=route_transaction,
    )
    
    # Task 3a: Manual review branch for high-risk transactions
    route_to_manual_review_task = PythonOperator(
        task_id="route_to_manual_review",
        python_callable=route_to_manual_review,
    )
    
    # Task 3b: Auto approval branch for low-risk transactions
    route_to_auto_approve_task = PythonOperator(
        task_id="route_to_auto_approve",
        python_callable=route_to_auto_approve,
    )
    
    # Task 4: Final notification after both branches converge
    send_notification_task = PythonOperator(
        task_id="send_notification",
        python_callable=send_notification,
        trigger_rule=TriggerRule.NONE_FAILED_MIN_ONE_SUCCESS,
    )
    
    # Define dependencies
    analyze_transactions_task >> route_transaction_task
    route_transaction_task >> [route_to_manual_review_task, route_to_auto_approve_task]
    route_to_manual_review_task >> send_notification_task
    route_to_auto_approve_task >> send_notification_task