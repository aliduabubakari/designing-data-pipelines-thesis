from __future__ import annotations

import json
import random
from datetime import datetime, timedelta

from airflow.models.dag import DAG
from airflow.operators.python import BranchPythonOperator, PythonOperator
from airflow.utils.trigger_rule import TriggerRule

default_args = {
    "owner": "airflow",
    "depends_on_past": False,
    "start_date": datetime(2024, 1, 1),
    "retries": 2,
    "retry_delay": timedelta(minutes=5),
}

with DAG(
    dag_id="content_moderation_pipeline",
    default_args=default_args,
    schedule_interval="@daily",
    catchup=False,
    tags=["content_moderation"],
    description="Scan user-generated content, apply toxicity-based routing, and audit actions",
) as dag:
    def scan_csv_function(**context):
        """Scan the CSV file of user-generated content."""
        # Simulate scanning CSV file
        scan_results = {
            "content_id": "content_123",
            "user_id": "user_456",
            "content_text": "Sample user content for moderation",
            "timestamp": datetime.now().isoformat(),
        }
        # Push scan results to XCom
        context["task_instance"].xcom_push(key="scan_results", value=scan_results)
        return "scan_results"

    def toxicity_check_function(**context):
        """Evaluate toxicity and choose the downstream moderation path."""
        # Get scan results from XCom
        scan_results = context["task_instance"].xcom_pull(
            task_ids="scan_csv", key="scan_results"
        )
        
        # Simulate toxicity score calculation (0.0 to 1.0)
        toxicity_score = random.random()
        
        # Apply toxicity threshold of 0.7
        if toxicity_score > 0.7:
            routing_decision = "remove_and_flag"
        else:
            routing_decision = "publish"
        
        # Store routing decision and toxicity score
        decision_data = {
            "routing_decision": routing_decision,
            "toxicity_score": toxicity_score,
            "scan_results": scan_results,
        }
        context["task_instance"].xcom_push(key="routing_decision", value=decision_data)
        
        # Return the task ID to branch to
        return routing_decision

    def remove_and_flag_content_function(**context):
        """Remove toxic content and flag the associated account for review."""
        # Get routing decision from XCom
        routing_data = context["task_instance"].xcom_pull(
            task_ids="toxicity_check", key="routing_decision"
        )
        scan_results = routing_data["scan_results"]
        
        # Simulate removal and flagging action
        removal_action_results = {
            "action": "removed_and_flagged",
            "content_id": scan_results["content_id"],
            "user_id": scan_results["user_id"],
            "reason": "toxic_content",
            "timestamp": datetime.now().isoformat(),
        }
        
        # Push removal results to XCom
        context["task_instance"].xcom_push(
            key="removal_action_results", value=removal_action_results
        )
        return "removal_action_results"

    def publish_content_function(**context):
        """Publish safe content to the platform."""
        # Get routing decision from XCom
        routing_data = context["task_instance"].xcom_pull(
            task_ids="toxicity_check", key="routing_decision"
        )
        scan_results = routing_data["scan_results"]
        
        # Simulate publishing action
        publication_results = {
            "action": "published",
            "content_id": scan_results["content_id"],
            "user_id": scan_results["user_id"],
            "platform": "main_platform",
            "timestamp": datetime.now().isoformat(),
        }
        
        # Push publication results to XCom
        context["task_instance"].xcom_push(
            key="publication_results", value=publication_results
        )
        return "publication_results"

    def audit_log_function(**context):
        """Write an audit-log entry for the moderation action."""
        # Try to get removal results first
        removal_results = context["task_instance"].xcom_pull(
            task_ids="remove_and_flag_content", key="removal_action_results"
        )
        
        # Try to get publication results
        publication_results = context["task_instance"].xcom_pull(
            task_ids="publish_content", key="publication_results"
        )
        
        # Determine which action was taken
        if removal_results:
            action_data = removal_results
        elif publication_results:
            action_data = publication_results
        else:
            # Fallback to routing decision
            routing_data = context["task_instance"].xcom_pull(
                task_ids="toxicity_check", key="routing_decision"
            )
            action_data = {"routing_decision": routing_data["routing_decision"]}
        
        # Create audit log entry
        audit_log_entry = {
            "audit_id": f"audit_{datetime.now().timestamp()}",
            "action_taken": action_data.get("action", "unknown"),
            "content_id": action_data.get("content_id", "unknown"),
            "user_id": action_data.get("user_id", "unknown"),
            "timestamp": datetime.now().isoformat(),
            "pipeline_run_id": context["task_instance"].run_id,
        }
        
        # Push audit log entry to XCom
        context["task_instance"].xcom_push(
            key="audit_log_entry", value=audit_log_entry
        )
        
        # Log the audit entry
        print(f"Audit Log Entry: {json.dumps(audit_log_entry, indent=2)}")
        return "audit_log_entry"

    # Define tasks
    scan_csv = PythonOperator(
        task_id="scan_csv",
        python_callable=scan_csv_function,
    )

    toxicity_check = BranchPythonOperator(
        task_id="toxicity_check",
        python_callable=toxicity_check_function,
    )

    remove_and_flag_content = PythonOperator(
        task_id="remove_and_flag_content",
        python_callable=remove_and_flag_content_function,
    )

    publish_content = PythonOperator(
        task_id="publish_content",
        python_callable=publish_content_function,
    )

    audit_log = PythonOperator(
        task_id="audit_log",
        python_callable=audit_log_function,
        trigger_rule=TriggerRule.NONE_FAILED_MIN_ONE_SUCCESS,
    )

    # Define dependencies
    scan_csv >> toxicity_check
    toxicity_check >> [remove_and_flag_content, publish_content]
    remove_and_flag_content >> audit_log
    publish_content >> audit_log