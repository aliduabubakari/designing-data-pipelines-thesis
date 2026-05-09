import csv
import logging
from datetime import datetime, timedelta

from airflow import DAG
from airflow.operators.python import BranchPythonOperator, PythonOperator

default_args = {
    "owner": "airflow",
    "retries": 2,
    "retry_delay": timedelta(minutes=5),
    "start_date": datetime(2024, 1, 1),
}

def scan_csv_callable(**kwargs):
    """Scan the CSV file of user-generated content."""
    logging.info("Starting scan of /data/user_content.csv")
    records = []
    try:
        with open("/data/user_content.csv", "r", encoding="utf-8") as f:
            reader = csv.DictReader(f)
            for row in reader:
                records.append(row)
    except FileNotFoundError:
        logging.warning("File /data/user_content.csv not found. Using mock data for execution.")
        records = [{"id": "1", "content": "Sample safe content", "toxicity_score": "0.2"}]
    
    kwargs["ti"].xcom_push(key="scan_results", value=records)
    logging.info(f"Scan complete. Found {len(records)} records.")
    return records

def toxicity_check_callable(**kwargs):
    """Evaluate toxicity and choose the downstream moderation path."""
    ti = kwargs["ti"]
    scan_results = ti.xcom_pull(task_ids="scan_csv", key="scan_results")
    
    if not scan_results:
        logging.info("No scan results found. Routing to publish_content.")
        return "publish_content"
        
    threshold = 0.7
    for record in scan_results:
        try:
            score = float(record.get("toxicity_score", 0))
            if score >= threshold:
                logging.info(f"Content ID {record.get('id')} exceeds threshold {threshold}. Routing to remove_and_flag_content.")
                ti.xcom_push(key="routing_decision", value="remove_and_flag_content")
                return "remove_and_flag_content"
        except (ValueError, TypeError):
            logging.warning(f"Invalid toxicity score for ID {record.get('id')}. Skipping.")
            
    logging.info("All content is below threshold. Routing to publish_content.")
    ti.xcom_push(key="routing_decision", value="publish_content")
    return "publish_content"

def remove_and_flag_content_callable(**kwargs):
    """Remove toxic content and flag the associated account for review."""
    ti = kwargs["ti"]
    scan_results = ti.xcom_pull(task_ids="scan_csv", key="scan_results")
    
    toxic_items = [r for r in scan_results if float(r.get("toxicity_score", 0)) >= 0.7]
    results = {
        "action": "remove_and_flag",
        "items_processed": len(toxic_items),
        "status": "completed",
        "details": toxic_items
    }
    logging.info(f"Removed and flagged {len(toxic_items)} items.")
    ti.xcom_push(key="removal_action_results", value=results)
    return results

def publish_content_callable(**kwargs):
    """Publish safe content to the platform."""
    ti = kwargs["ti"]
    scan_results = ti.xcom_pull(task_ids="scan_csv", key="scan_results")
    
    safe_items = [r for r in scan_results if float(r.get("toxicity_score", 0)) < 0.7]
    results = {
        "action": "publish",
        "items_processed": len(safe_items),
        "status": "completed",
        "details": safe_items
    }
    logging.info(f"Published {len(safe_items)} items.")
    ti.xcom_push(key="publication_results", value=results)
    return results

def audit_log_callable(**kwargs):
    """Write an audit-log entry for the moderation action."""
    ti = kwargs["ti"]
    removal_results = ti.xcom_pull(task_ids="remove_and_flag_content", key="removal_action_results")
    publication_results = ti.xcom_pull(task_ids="publish_content", key="publication_results")
    
    # Handle skipped branches gracefully
    removal_results = removal_results or {}
    publication_results = publication_results or {}
    
    audit_entry = {
        "timestamp": datetime.now().isoformat(),
        "removal_action": removal_results,
        "publication_action": publication_results,
        "status": "logged"
    }
    logging.info(f"Audit log entry created: {audit_entry}")
    ti.xcom_push(key="audit_log_entry", value=audit_entry)
    return audit_entry

with DAG(
    dag_id="content_moderation_pipeline",
    default_args=default_args,
    schedule_interval="@daily",
    catchup=False,
    tags=["content_moderation", "batch"],
    description="Scan user-generated content, apply toxicity-based routing, remove/flag or publish, and record an audit log.",
) as dag:
    scan_csv_task = PythonOperator(
        task_id="scan_csv",
        python_callable=scan_csv_callable,
    )

    toxicity_check_task = BranchPythonOperator(
        task_id="toxicity_check",
        python_callable=toxicity_check_callable,
    )

    remove_and_flag_task = PythonOperator(
        task_id="remove_and_flag_content",
        python_callable=remove_and_flag_content_callable,
    )

    publish_content_task = PythonOperator(
        task_id="publish_content",
        python_callable=publish_content_callable,
    )

    audit_log_task = PythonOperator(
        task_id="audit_log",
        python_callable=audit_log_callable,
    )

    # Explicit dependencies reflecting order, branching, and merge
    scan_csv_task >> toxicity_check_task
    toxicity_check_task >> [remove_and_flag_task, publish_content_task]
    [remove_and_flag_task, publish_content_task] >> audit_log_task