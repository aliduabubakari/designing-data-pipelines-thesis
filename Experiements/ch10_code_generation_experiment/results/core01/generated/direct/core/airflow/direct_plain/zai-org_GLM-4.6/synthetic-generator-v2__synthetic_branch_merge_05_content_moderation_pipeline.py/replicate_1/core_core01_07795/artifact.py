from __future__ import annotations

import json
import random
from datetime import datetime, timedelta
from typing import Any, Dict, List

from airflow.models.dag import DAG
from airflow.operators.python import BranchPythonOperator, PythonOperator
from airflow.utils.trigger_rule import TriggerRule

# Default arguments for the DAG
default_args = {
    "owner": "airflow",
    "depends_on_past": False,
    "start_date": datetime(2024, 1, 1),
    "retries": 2,
    "retry_delay": timedelta(minutes=5),
    "email_on_failure": False,
    "email_on_retry": False,
}

# Toxicity threshold constant
TOXICITY_THRESHOLD = 0.7


def scan_csv(**context: Any) -> Dict[str, Any]:
    """Scan the CSV file of user-generated content."""
    # Simulate scanning CSV file
    # In a real implementation, this would read and parse /data/user_content.csv
    mock_content = [
        {"id": 1, "text": "This is a nice comment", "user_id": 101},
        {"id": 2, "text": "This is a toxic comment", "user_id": 102},
        {"id": 3, "text": "Another safe comment", "user_id": 103},
    ]
    
    # Add toxicity scores (simulated)
    for item in mock_content:
        item["toxicity_score"] = random.uniform(0.0, 1.0)
    
    scan_results = {
        "content": mock_content,
        "total_items": len(mock_content),
        "scan_timestamp": datetime.utcnow().isoformat(),
    }
    
    # Push results to XCom
    task_instance = context["task_instance"]
    task_instance.xcom_push(key="scan_results", value=scan_results)
    
    print(f"Scanned {scan_results['total_items']} items")
    return scan_results


def toxicity_check(**context: Any) -> str:
    """Evaluate toxicity and choose the downstream moderation path."""
    task_instance = context["task_instance"]
    scan_results = task_instance.xcom_pull(task_ids="scan_csv", key="scan_results")
    
    if not scan_results:
        raise ValueError("No scan results found")
    
    # Calculate average toxicity
    total_toxicity = sum(item["toxicity_score"] for item in scan_results["content"])
    avg_toxicity = total_toxicity / len(scan_results["content"])
    
    # Determine routing decision
    routing_decision = {
        "average_toxicity": avg_toxicity,
        "threshold": TOXICITY_THRESHOLD,
        "route_to_removal": avg_toxicity > TOXICITY_THRESHOLD,
        "decision_timestamp": datetime.utcnow().isoformat(),
    }
    
    # Push routing decision to XCom
    task_instance.xcom_push(key="routing_decision", value=routing_decision)
    
    print(f"Average toxicity: {avg_toxicity:.3f}")
    print(f"Threshold: {TOXICITY_THRESHOLD}")
    print(f"Routing decision: {'REMOVAL' if routing_decision['route_to_removal'] else 'PUBLISH'}")
    
    # Return the next task to execute
    return "remove_and_flag_content" if routing_decision["route_to_removal"] else "publish_content"


def remove_and_flag_content(**context: Any) -> Dict[str, Any]:
    """Remove toxic content and flag the associated account for review."""
    task_instance = context["task_instance"]
    scan_results = task_instance.xcom_pull(task_ids="scan_csv", key="scan_results")
    routing_decision = task_instance.xcom_pull(task_ids="toxicity_check", key="routing_decision")
    
    # Simulate removal and flagging
    removed_items = []
    flagged_accounts = set()
    
    for item in scan_results["content"]:
        if item["toxicity_score"] > TOXICITY_THRESHOLD:
            removed_items.append(item["id"])
            flagged_accounts.add(item["user_id"])
    
    removal_action_results = {
        "removed_items": removed_items,
        "flagged_accounts": list(flagged_accounts),
        "removal_timestamp": datetime.utcnow().isoformat(),
        "routing_decision": routing_decision,
    }
    
    # Push results to XCom
    task_instance.xcom_push(key="removal_action_results", value=removal_action_results)
    
    print(f"Removed {len(removed_items)} items")
    print(f"Flagged {len(flagged_accounts)} accounts")
    
    return removal_action_results


def publish_content(**context: Any) -> Dict[str, Any]:
    """Publish safe content to the platform."""
    task_instance = context["task_instance"]
    scan_results = task_instance.xcom_pull(task_ids="scan_csv", key="scan_results")
    routing_decision = task_instance.xcom_pull(task_ids="toxicity_check", key="routing_decision")
    
    # Simulate publishing safe content
    published_items = []
    
    for item in scan_results["content"]:
        if item["toxicity_score"] <= TOXICITY_THRESHOLD:
            published_items.append(item["id"])
    
    publication_results = {
        "published_items": published_items,
        "publication_timestamp": datetime.utcnow().isoformat(),
        "routing_decision": routing_decision,
    }
    
    # Push results to XCom
    task_instance.xcom_push(key="publication_results", value=publication_results)
    
    print(f"Published {len(published_items)} items")
    
    return publication_results


def audit_log(**context: Any) -> Dict[str, Any]:
    """Write an audit-log entry for the moderation action."""
    task_instance = context["task_instance"]
    
    # Pull results from both possible paths
    removal_action_results = task_instance.xcom_pull(
        task_ids="remove_and_flag_content", key="removal_action_results"
    )
    publication_results = task_instance.xcom_pull(
        task_ids="publish_content", key="publication_results"
    )
    routing_decision = task_instance.xcom_pull(
        task_ids="toxicity_check", key="routing_decision"
    )
    
    # Determine which path was taken
    if removal_action_results:
        action_type = "REMOVAL_AND_FLAG"
        action_details = removal_action_results
    elif publication_results:
        action_type = "PUBLISH"
        action_details = publication_results
    else:
        raise ValueError("No action results found")
    
    audit_log_entry = {
        "action_type": action_type,
        "action_details": action_details,
        "routing_decision": routing_decision,
        "audit_timestamp": datetime.utcnow().isoformat(),
        "dag_run_id": context["dag_run"].run_id,
    }
    
    # In a real implementation, this would write to an audit log system
    print("AUDIT LOG ENTRY:")
    print(json.dumps(audit_log_entry, indent=2))
    
    return audit_log_entry


with DAG(
    dag_id="content_moderation_pipeline",
    default_args=default_args,
    schedule_interval="@daily",
    catchup=False,
    description="Content moderation pipeline with toxicity-based routing",
    tags=["content_moderation", "batch", "branch_merge"],
) as dag:
    
    # Task 1: Scan CSV file
    scan_csv_task = PythonOperator(
        task_id="scan_csv",
        python_callable=scan_csv,
    )
    
    # Task 2: Check toxicity and branch
    toxicity_check_task = BranchPythonOperator(
        task_id="toxicity_check",
        python_callable=toxicity_check,
    )
    
    # Task 3a: Remove and flag content (toxic path)
    remove_and_flag_content_task = PythonOperator(
        task_id="remove_and_flag_content",
        python_callable=remove_and_flag_content,
    )
    
    # Task 3b: Publish content (safe path)
    publish_content_task = PythonOperator(
        task_id="publish_content",
        python_callable=publish_content,
    )
    
    # Task 4: Audit log (merge point)
    audit_log_task = PythonOperator(
        task_id="audit_log",
        python_callable=audit_log,
        trigger_rule=TriggerRule.NONE_FAILED_MIN_ONE_SUCCESS,
    )
    
    # Define dependencies
    scan_csv_task >> toxicity_check_task
    toxicity_check_task >> [remove_and_flag_content_task, publish_content_task]
    [remove_and_flag_content_task, publish_content_task] >> audit_log_task