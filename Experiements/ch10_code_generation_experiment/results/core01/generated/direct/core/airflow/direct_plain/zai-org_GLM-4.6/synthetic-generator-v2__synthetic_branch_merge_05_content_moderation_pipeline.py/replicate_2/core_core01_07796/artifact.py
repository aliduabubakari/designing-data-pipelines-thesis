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
        content_data = [
            {"id": i, "content": f"User content {i}", "toxicity_score": random.uniform(0, 1)}
            for i in range(1, 11)
        ]
        context["task_instance"].xcom_push(key="scan_results", value=content_data)
        return f"Scanned {len(content_data)} content entries"

    def toxicity_check_function(**context):
        """Evaluate toxicity and choose the downstream moderation path."""
        scan_results = context["task_instance"].xcom_pull(task_ids="scan_csv", key="scan_results")
        
        # Check if any content exceeds toxicity threshold
        toxicity_threshold = 0.7
        toxic_content = [item for item in scan_results if item["toxicity_score"] > toxicity_threshold]
        
        # Store routing decision
        routing_decision = {
            "has_toxic_content": len(toxic_content) > 0,
            "toxic_count": len(toxic_content),
            "safe_count": len(scan_results) - len(toxic_content),
            "threshold": toxicity_threshold
        }
        context["task_instance"].xcom_push(key="routing_decision", value=routing_decision)
        
        # Return branch decision
        if routing_decision["has_toxic_content"]:
            return "remove_and_flag_content"
        else:
            return "publish_content"

    def remove_and_flag_content_function(**context):
        """Remove toxic content and flag the associated account for review."""
        scan_results = context["task_instance"].xcom_pull(task_ids="scan_csv", key="scan_results")
        routing_decision = context["task_instance"].xcom_pull(task_ids="toxicity_check", key="routing_decision")
        
        toxicity_threshold = routing_decision["threshold"]
        toxic_content = [item for item in scan_results if item["toxicity_score"] > toxicity_threshold]
        
        # Simulate removal and flagging
        removal_results = {
            "removed_count": len(toxic_content),
            "flagged_accounts": [f"user_{item['id']}" for item in toxic_content],
            "action": "removed_and_flagged",
            "timestamp": datetime.utcnow().isoformat()
        }
        
        context["task_instance"].xcom_push(key="removal_action_results", value=removal_results)
        return f"Removed and flagged {len(toxic_content)} toxic content items"

    def publish_content_function(**context):
        """Publish safe content to the platform."""
        scan_results = context["task_instance"].xcom_pull(task_ids="scan_csv", key="scan_results")
        routing_decision = context["task_instance"].xcom_pull(task_ids="toxicity_check", key="routing_decision")
        
        toxicity_threshold = routing_decision["threshold"]
        safe_content = [item for item in scan_results if item["toxicity_score"] <= toxicity_threshold]
        
        # Simulate publishing
        publication_results = {
            "published_count": len(safe_content),
            "published_ids": [item["id"] for item in safe_content],
            "action": "published",
            "timestamp": datetime.utcnow().isoformat()
        }
        
        context["task_instance"].xcom_push(key="publication_results", value=publication_results)
        return f"Published {len(safe_content)} safe content items"

    def audit_log_function(**context):
        """Write an audit-log entry for the moderation action."""
        routing_decision = context["task_instance"].xcom_pull(task_ids="toxicity_check", key="routing_decision")
        
        # Get results from whichever branch was taken
        removal_results = context["task_instance"].xcom_pull(
            task_ids="remove_and_flag_content", 
            key="removal_action_results"
        )
        publication_results = context["task_instance"].xcom_pull(
            task_ids="publish_content", 
            key="publication_results"
        )
        
        # Create audit log entry
        audit_entry = {
            "pipeline_run_id": context["task_instance"].run_id,
            "execution_date": context["execution_date"].isoformat(),
            "routing_decision": routing_decision,
            "removal_action": removal_results,
            "publication_action": publication_results,
            "audit_timestamp": datetime.utcnow().isoformat()
        }
        
        # Simulate writing to audit log
        context["task_instance"].xcom_push(key="audit_log_entry", value=audit_entry)
        return f"Audit log entry created for run {context['task_instance'].run_id}"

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

    # Set up dependencies
    scan_csv >> toxicity_check
    toxicity_check >> [remove_and_flag_content, publish_content]
    [remove_and_flag_content, publish_content] >> audit_log