import logging
from datetime import datetime, timedelta
from airflow import DAG
from airflow.operators.python import PythonOperator, BranchPythonOperator
from airflow.utils.trigger_rule import TriggerRule

# Configuration
CSV_FILE_PATH = '/data/user_content.csv'
TOXICITY_THRESHOLD = 0.7

def scan_csv(**kwargs):
    logging.info(f"Scanning CSV file at {CSV_FILE_PATH}")
    # Mocking the scan of user-generated content
    # In a real scenario, this would read the CSV and return a list of records
    scan_results = [
        {"id": 1, "content": "I love this product!", "user": "user_a"},
        {"id": 2, "content": "I hate everything and everyone!", "user": "user_b"},
    ]
    kwargs['ti'].xcom_push(key='scan_results', value=scan_results)
    return scan_results

def toxicity_check(**kwargs):
    ti = kwargs['ti']
    scan_results = ti.xcom_pull(task_ids='scan_csv', key='scan_results')
    
    if not scan_results:
        logging.warning("No content found to check.")
        return 'publish_content'

    # Mocking toxicity evaluation logic
    # For demonstration, we check if any content is "toxic" based on a simple keyword
    # In production, this would call a ML model or API
    is_toxic = any("hate" in item['content'].lower() for item in scan_results)
    
    # Logic: If toxicity > threshold (simulated by is_toxic), route to removal
    if is_toxic:
        logging.info(f"Toxicity detected above threshold {TOXICITY_THRESHOLD}. Routing to removal.")
        return 'remove_and_flag_content'
    else:
        logging.info(f"Content is safe. Routing to publication.")
        return 'publish_content'

def remove_and_flag_content(**kwargs):
    ti = kwargs['ti']
    scan_results = ti.xcom_pull(task_ids='scan_csv', key='scan_results')
    logging.info("Removing toxic content and flagging accounts.")
    
    # Mocking removal action
    removal_results = {"action": "removed", "count": len(scan_results), "status": "flagged"}
    ti.xcom_push(key='removal_action_results', value=removal_results)
    return removal_results

def publish_content(**kwargs):
    ti = kwargs['ti']
    scan_results = ti.xcom_pull(task_ids='scan_csv', key='scan_results')
    logging.info("Publishing safe content to the platform.")
    
    # Mocking publication action
    publication_results = {"action": "published", "count": len(scan_results), "status": "success"}
    ti.xcom_push(key='publication_results', value=publication_results)
    return publication_results

def audit_log(**kwargs):
    ti = kwargs['ti']
    removal_res = ti.xcom_pull(task_ids='remove_and_flag_content', key='removal_action_results')
    publish_res = ti.xcom_pull(task_ids='publish_content', key='publication_results')
    
    action_taken = removal_res if removal_res else publish_res
    logging.info(f"Writing audit log entry: {action_taken}")
    
    audit_log_entry = {
        "timestamp": datetime.now().isoformat(),
        "details": action_taken
    }
    return audit_log_entry

default_args = {
    'owner': 'airflow',
    'depends_on_past': False,
    'start_date': datetime(2024, 1, 1),
    'email_on_failure': False,
    'email_on_retry': False,
    'retries': 2,
    'retry_delay': timedelta(minutes=5),
}

with DAG(
    dag_id='synthetic-generator-v2__synthetic_branch_merge_05_content_moderation_pipeline',
    default_args=default_args,
    description='Scan user-generated content, apply toxicity routing, and audit results',
    schedule_interval='@daily',
    catchup=False,
    tags=['content_moderation', 'batch'],
) as dag:

    scan_csv_task = PythonOperator(
        task_id='scan_csv',
        python_callable=scan_csv,
    )

    toxicity_check_task = BranchPythonOperator(
        task_id='toxicity_check',
        python_callable=toxicity_check,
    )

    remove_and_flag_task = PythonOperator(
        task_id='remove_and_flag_content',
        python_callable=remove_and_flag_content,
    )

    publish_content_task = PythonOperator(
        task_id='publish_content',
        python_callable=publish_content,
    )

    audit_log_task = PythonOperator(
        task_id='audit_log',
        python_callable=audit_log,
        trigger_rule=TriggerRule.ONE_SUCCESS,
    )

    # Topology: scan_csv -> toxicity_check -> (remove_and_flag_content OR publish_content) -> audit_log
    scan_csv_task >> toxicity_check_task
    toxicity_check_task >> [remove_and_flag_task, publish_content_task]
    remove_and_flag_task >> audit_log_task
    publish_content_task >> audit_log_task