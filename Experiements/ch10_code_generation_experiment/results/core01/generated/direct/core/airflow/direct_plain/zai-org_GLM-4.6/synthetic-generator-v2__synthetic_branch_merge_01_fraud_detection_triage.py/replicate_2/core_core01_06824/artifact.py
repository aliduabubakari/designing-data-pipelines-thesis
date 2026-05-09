from __future__ import annotations

import datetime
import os
import random
from typing import Dict, List

from airflow.models.dag import DAG
from airflow.operators.python import BranchPythonOperator, PythonOperator
from airflow.utils.trigger_rule import TriggerRule

# Default arguments for the DAG
default_args = {
    "owner": "airflow",
    "depends_on_past": False,
    "retries": 2,
    "retry_delay": datetime.timedelta(minutes=5),
    "start_date": datetime.datetime(2024, 1, 1),
}

with DAG(
    dag_id="fraud_detection_triage",
    default_args=default_args,
    schedule_interval="@daily",
    catchup=False,
    tags=["fraud_detection", "branch_merge"],
    description="Process daily transactions, compute risk scores, route by risk, and converge paths",
) as dag:
    
    def analyze_transactions_callable(**context) -> Dict[str, float]:
        """Analyze transaction batch and calculate risk scores."""
        # Simulate reading transaction batch file
        transaction_file = os.path.join(
            context["dag_run"].conf.get("data_path", "/opt/airflow/data"),
            "transaction_batch.csv"
        )
        
        # Simulate risk score calculation
        # In real implementation, this would read the CSV and compute actual risk scores
        risk_scores = {
            "transaction_1": random.uniform(0.0, 1.0),
            "transaction_2": random.uniform(0.0, 1.0),
            "transaction_3": random.uniform(0.0, 1.0),
        }
        
        # Calculate average risk score for routing decision
        avg_risk = sum(risk_scores.values()) / len(risk_scores)
        
        # Push risk scores to XCom
        context["task_instance"].xcom_push(key="risk_scores", value=risk_scores)
        context["task_instance"].xcom_push(key="avg_risk_score", value=avg_risk)
        
        print(f"Analyzed transactions with average risk score: {avg_risk:.3f}")
        return risk_scores

    def route_transaction_callable(**context) -> str:
        """Apply routing logic based on computed risk score."""
        # Get average risk score from previous task
        avg_risk_score = context["task_instance"].xcom_pull(
            task_ids="analyze_transactions", key="avg_risk_score"
        )
        
        # Default threshold (unknown in spec, using 0.5 as default)
        risk_threshold = 0.5
        
        # Make routing decision
        if avg_risk_score > risk_threshold:
            routing_decision = "manual_review"
            print(f"High risk detected ({avg_risk_score:.3f} > {risk_threshold}), routing to manual review")
        else:
            routing_decision = "auto_approve"
            print(f"Low risk detected ({avg_risk_score:.3f} <= {risk_threshold}), routing to auto approval")
        
        # Push routing decision to XCom
        context["task_instance"].xcom_push(key="routing_decision", value=routing_decision)
        
        # Return the task ID to branch to
        return f"route_to_{routing_decision}"

    def route_to_manual_review_callable(**context) -> str:
        """Process high-risk transactions through manual review."""
        # Get routing decision
        routing_decision = context["task_instance"].xcom_pull(
            task_ids="route_transaction", key="routing_decision"
        )
        
        # Get risk scores
        risk_scores = context["task_instance"].xcom_pull(
            task_ids="analyze_transactions", key="risk_scores"
        )
        
        # Simulate manual review processing
        manual_review_status = {
            "status": "completed",
            "reviewed_transactions": len(risk_scores),
            "high_risk_count": sum(1 for score in risk_scores.values() if score > 0.5),
            "timestamp": datetime.datetime.now().isoformat(),
        }
        
        # Push status to XCom
        context["task_instance"].xcom_push(key="manual_review_status", value=manual_review_status)
        
        print(f"Manual review completed: {manual_review_status}")
        return "manual_review_completed"

    def route_to_auto_approve_callable(**context) -> str:
        """Auto-approve low-risk transactions."""
        # Get routing decision
        routing_decision = context["task_instance"].xcom_pull(
            task_ids="route_transaction", key="routing_decision"
        )
        
        # Get risk scores
        risk_scores = context["task_instance"].xcom_pull(
            task_ids="analyze_transactions", key="risk_scores"
        )
        
        # Simulate auto-approval processing
        auto_approval_status = {
            "status": "approved",
            "approved_transactions": len(risk_scores),
            "low_risk_count": sum(1 for score in risk_scores.values() if score <= 0.5),
            "timestamp": datetime.datetime.now().isoformat(),
        }
        
        # Push status to XCom
        context["task_instance"].xcom_push(key="auto_approval_status", value=auto_approval_status)
        
        print(f"Auto approval completed: {auto_approval_status}")
        return "auto_approval_completed"

    def send_notification_callable(**context) -> str:
        """Send final processing notification after branch completion."""
        # Get statuses from both routes
        manual_review_status = context["task_instance"].xcom_pull(
            task_ids="route_to_manual_review", key="manual_review_status"
        )
        auto_approval_status = context["task_instance"].xcom_pull(
            task_ids="route_to_auto_approve", key="auto_approval_status"
        )
        
        # Get routing decision
        routing_decision = context["task_instance"].xcom_pull(
            task_ids="route_transaction", key="routing_decision"
        )
        
        # Prepare notification content
        notification = {
            "pipeline": "fraud_detection_triage",
            "execution_date": context["execution_date"].isoformat(),
            "routing_decision": routing_decision,
            "manual_review": manual_review_status,
            "auto_approval": auto_approval_status,
            "status": "processing_complete",
        }
        
        # In real implementation, this would send email, Slack, or other notification
        print(f"Processing complete notification: {notification}")
        
        return "notification_sent"

    # Task definitions
    analyze_transactions = PythonOperator(
        task_id="analyze_transactions",
        python_callable=analyze_transactions_callable,
    )

    route_transaction = BranchPythonOperator(
        task_id="route_transaction",
        python_callable=route_transaction_callable,
    )

    route_to_manual_review = PythonOperator(
        task_id="route_to_manual_review",
        python_callable=route_to_manual_review_callable,
    )

    route_to_auto_approve = PythonOperator(
        task_id="route_to_auto_approve",
        python_callable=route_to_auto_approve_callable,
    )

    send_notification = PythonOperator(
        task_id="send_notification",
        python_callable=send_notification_callable,
        trigger_rule=TriggerRule.NONE_FAILED_MIN_ONE_SUCCESS,  # Wait for at least one branch to succeed
    )

    # Define task dependencies
    analyze_transactions >> route_transaction
    route_transaction >> [route_to_manual_review, route_to_auto_approve]
    route_to_manual_review >> send_notification
    route_to_auto_approve >> send_notification