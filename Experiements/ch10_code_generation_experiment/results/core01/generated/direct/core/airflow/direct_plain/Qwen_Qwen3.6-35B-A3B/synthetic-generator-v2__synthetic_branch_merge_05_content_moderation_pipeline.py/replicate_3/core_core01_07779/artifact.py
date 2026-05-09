import logging
from datetime import datetime, timedelta

from airflow import DAG
from airflow.operators.python import PythonOperator, BranchPythonOperator

default_args = {
    "owner": "airflow",
    "start_date": datetime(2024, 1, 1),
    "catchup": False,
    "retries": 2,
    "retry_delay": timedelta(minutes=5),
}


def scan_csv_callable(**kwargs):
    """Scan the CSV file of user-generated content."""
    logging.info("Scanning /data/user_content.csv")
    # Assumption: In production, this would parse the CSV and return structured records.
    return {
        "scan_results": [
            {"id": 1, "text": "Hello world, this is safe content."},
            {"id": 2, "text": "This contains toxic language."}
        ]
    }


def toxicity_check_callable(**kwargs):
    """Evaluate toxicity and choose the downstream moderation path."""
    ti = kwargs["ti"]
    scan_data = ti.xcom_pull(task_ids="scan_csv") or {}
    # Assumption: Toxicity threshold is 0.7. Simulated via keyword/model check.
    has_toxic = any("toxic" in item.get("text", "").lower() for item in scan_data.get("scan_results", []))
    if has_toxic:
        logging.info("Toxic content detected. Routing to remove_and_flag_content.")
        return "remove_and_flag_content"
    else:
        logging.info("No toxic content detected. Routing to publish_content.")
        return "publish_content"


def remove_and_flag_content_callable(**kwargs):
    """Remove toxic content and flag the associated account for review."""
    logging.info("Removing toxic content and flagging account for review.")
    return {"removal_action_results": {"status": "removed", "flagged": True}}


def publish_content_callable(**kwargs):
    """Publish safe content to the platform."""
    logging.info("Publishing safe content to the platform.")
    return {"publication_results": {"status": "published", "platform": "main"}}


def audit_log_callable(**kwargs):
    """Write an audit-log entry for the moderation action."""
    ti = kwargs["ti"]
    removal_results = ti.xcom_pull(task_ids="remove_and_flag_content") or {}
    publication_results = ti.xcom_pull(task_ids="publish_content") or {}
    # Assumption: Audit log sinks to a database or file. Here we log and return the entry.
    audit_entry = {
        "audit_log_entry": {
            "timestamp": datetime.utcnow().isoformat(),
            "removal_action": removal_results,
            "publication_action": publication_results
        }
    }
    logging.info(f"Audit log entry created: {audit_entry}")
    return audit_entry


with DAG(
    dag_id="content_moderation_pipeline",
    default_args=default_args,
    schedule_interval="@daily",
    catchup=False,
    doc_md="Content Moderation Pipeline: Scans, routes, moderates, and audits user content.",
) as dag:

    scan_csv = PythonOperator(
        task_id="scan_csv",
        python_callable=scan_csv_callable,
    )

    toxicity_check = BranchPythonOperator(
        task_id="toxicity_check",
        python_callable=toxicity_check_callable,
    )

    remove_and_flag_content = PythonOperator(
        task_id="remove_and_flag_content",
        python_callable=remove_and_flag_content_callable,
    )

    publish_content = PythonOperator(
        task_id="publish_content",
        python_callable=publish_content_callable,
    )

    audit_log = PythonOperator(
        task_id="audit_log",
        python_callable=audit_log_callable,
    )

    scan_csv >> toxicity_check
    toxicity_check >> [remove_and_flag_content, publish_content]
    remove_and_flag_content >> audit_log
    publish_content >> audit_log