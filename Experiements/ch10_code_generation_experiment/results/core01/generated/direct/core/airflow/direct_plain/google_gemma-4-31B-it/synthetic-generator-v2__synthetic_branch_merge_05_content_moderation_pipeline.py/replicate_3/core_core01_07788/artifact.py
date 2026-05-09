from datetime import datetime, timedelta
import logging

from airflow import DAG
from airflow.operators.python import PythonOperator, BranchPythonOperator
from airflow.utils.trigger_rule import TriggerRule

# Default arguments for the DAG
default_args = {
    'owner': 'airflow',
    'depends_on_past': False,
    'start_date': datetime(2024, 1, 1),
    'email_on_failure': False,
    'email_on_retry': False,
    'retries': 2,
    'retry_delay': timedelta(minutes=5),
}

def scan_csv_func(**kwargs):
    """
    Objective: Scan the CSV file of user-generated content.
    Inputs: /data/user_content.csv
    Outputs: scan_results
    """
    logging.info("Scanning /data/user_content.csv for user-generated content...")
    # Mocking the scan results
    scan_results = [
        {"id": 1, "content": "I love this product!", "toxicity": 0.1},
        {"id": 2, "content": "I hate everything and everyone!", "toxicity": 0.9},
        {"id": 3, "content": "This is a neutral statement.", "toxicity": 0.3},
    ]
    kwargs['ti'].xcom_push(key='scan_results', value=scan_results)
    logging.info(f"Scan complete. Found {len(scan_results)} items.")

def toxicity_check_func(**kwargs):
    """
    Objective: Evaluate toxicity and choose the downstream moderation path.
    Inputs: scan_results
    Outputs: routing_decision
    """
    ti = kwargs['ti']
    scan_results = ti.xcom_pull(key='scan_results', task_ids='scan_csv')
    
    if not scan_results:
        logging.warning("No scan results found.")
        return 'publish_content'

    # Logic: If any content exceeds the 0.7 threshold, we route to removal/flagging
    # In a real scenario, this might be per-item, but for a DAG branch, we decide the path.
    has_toxic_content = any(item['toxicity'] > 0.7 for item in scan_results)
    
    if has_toxic_content:
        logging.info("Toxic content detected. Routing to remove_and_flag_content.")
        return 'remove_and_flag_content'
    else:
        logging.info("No toxic content detected. Routing to publish_content.")
        return 'publish_content'

def remove_and_flag_content_func(**kwargs):
    """
    Objective: Remove toxic content and flag the associated account for review.
    Inputs: scan_results
    Outputs: removal_action_results
    """
    ti = kwargs['ti']
    scan_results = ti.xcom_pull(key='scan_results', task_ids='scan_csv')
    
    toxic_items = [item for item in scan_results if item['toxicity'] > 0.7]
    logging.info(f"Removing and flagging {len(toxic_items)} toxic items.")
    
    removal_results = {"action": "removed", "count": len(toxic_items), "ids": [i['id'] for i in toxic_items]}
    ti.xcom_push(key='removal_action_results', value=removal_results)
    return removal_results

def publish_content_func(**kwargs):
    """
    Objective: Publish safe content to the platform.
    Inputs: scan_results
    Outputs: publication_results
    """
    ti = kwargs['ti']
    scan_results = ti.xcom_pull(key='scan_results', task_ids='scan_csv')
    
    safe_items = [item for item in scan_results if item['toxicity'] <= 0.7]
    logging.info(f"Publishing {len(safe_items)} safe items.")
    
    publication_results = {"action": "published", "count": len(safe_items), "ids": [i['id'] for i in safe_items]}
    ti.xcom_push(key='publication_results', value=publication_results)
    return publication_results

def audit_log_func(**kwargs):
    """
    Objective: Write an audit-log entry for the moderation action.
    Inputs: removal_action_results, publication_results
    Outputs: audit_log_entry
    """
    ti = kwargs['ti']
    removal_res = ti.xcom_pull(key='removal_action_results', task_ids='remove_and_flag_content')
    publish_res = ti.xcom_pull(key='publication_results', task_ids='publish_content')
    
    log_entry = {
        "timestamp": datetime.now().isoformat(),
        "removal_summary": removal_res if removal_res else "N/A",
        "publication_summary": publish_res if publish_res else "N/A"
    }
    logging.info(f"Writing audit log entry: {log_entry}")
    return log_entry

with DAG(
    dag_id='synthetic-generator-v2__synthetic_branch_merge_05_content_moderation_pipeline',
    default_args=default_args,
    description='Scan user-generated content, apply toxicity routing, and audit results',
    schedule_interval='@daily',
    catchup=False,
    tags=['content_moderation'],
) as dag:

    scan_csv = PythonOperator(
        task_id='scan_csv',
        python_callable=scan_csv_func,
    )

    toxicity_check = BranchPythonOperator(
        task_id='toxicity_check',
        python_callable=toxicity_check_func,
    )

    remove_and_flag_content = PythonOperator(
        task_id='remove_and_flag_content',
        python_callable=remove_and_flag_content_func,
    )

    publish_content = PythonOperator(
        task_id='publish_content',
        python_callable=publish_content_func,
    )

    audit_log = PythonOperator(
        task_id='audit_log',
        python_callable=audit_log_func,
        trigger_rule=TriggerRule.NONE_FAILED_MIN_ONE_SUCCESS,
    )

    # Topology: scan_csv -> toxicity_check -> (remove_and_flag_content OR publish_content) -> audit_log
    scan_csv >> toxicity_check
    toxicity_check >> [remove_and_flag_content, publish_content]
    remove_and_flag_content >> audit_log
    publish_content >> audit_log