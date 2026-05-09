from datetime import datetime, timedelta
from airflow import DAG
from airflow.operators.python import PythonOperator, BranchPythonOperator
from airflow.operators.empty import EmptyOperator

# Default arguments based on pipeline description
default_args = {
    'owner': 'content_moderation',
    'depends_on_past': False,
    'start_date': datetime(2024, 1, 1),
    'retries': 2,
    'retry_delay': timedelta(minutes=5),
}

def scan_csv_func(**kwargs):
    """Scan the CSV file of user-generated content."""
    file_path = '/data/user_content.csv'
    print(f"Scanning file: {file_path}")
    # Simulating scan results
    scan_results = [
        {'id': 1, 'content': 'Hello world', 'toxicity': 0.1},
        {'id': 2, 'content': 'Bad word example', 'toxicity': 0.9},
    ]
    kwargs['ti'].xcom_push(key='scan_results', value=scan_results)
    return scan_results

def toxicity_check_func(**kwargs):
    """Evaluate toxicity and choose the downstream moderation path."""
    ti = kwargs['ti']
    scan_results = ti.xcom_pull(task_ids='scan_csv', key='scan_results')
    threshold = 0.7
    
    # Logic to determine if any content in the batch is toxic
    # For the purpose of branching, we decide the path for the whole batch
    is_toxic_found = any(item['toxicity'] >= threshold for item in scan_results)
    
    if is_toxic_found:
        print("Toxicity detected. Routing to remove_and_flag_content.")
        return 'remove_and_flag_content'
    else:
        print("No toxicity detected. Routing to publish_content.")
        return 'publish_content'

def remove_and_flag_content_func(**kwargs):
    """Remove toxic content and flag the associated account for review."""
    ti = kwargs['ti']
    scan_results = ti.xcom_pull(task_ids='scan_csv', key='scan_results')
    print(f"Processing removal for: {scan_results}")
    removal_results = {"status": "success", "removed_ids": [item['id'] for item in scan_results if item['toxicity'] >= 0.7]}
    ti.xcom_push(key='removal_action_results', value=removal_results)
    return removal_results

def publish_content_func(**kwargs):
    """Publish safe content to the platform."""
    ti = kwargs['ti']
    scan_results = ti.xcom_pull(task_ids='scan_csv', key='scan_results')
    print(f"Processing publication for: {scan_results}")
    publication_results = {"status": "success", "published_ids": [item['id'] for item in scan_results if item['toxicity'] < 0.7]}
    ti.xcom_push(key='publication_results', value=publication_results)
    return publication_results

def audit_log_func(**kwargs):
    """Write an audit-log entry for the moderation action."""
    ti = kwargs['ti']
    # Pull results from whichever branch was executed
    removal_results = ti.xcom_pull(task_ids='remove_and_flag_content', key='removal_action_results')
    publication_results = ti.xcom_pull(task_ids='publish_content', key='publication_results')
    
    print(f"Audit Log - Removal Results: {removal_results}")
    print(f"Audit Log - Publication Results: {publication_results}")
    
    audit_log_entry = {"status": "logged", "timestamp": datetime.now().isoformat()}
    ti.xcom_push(key='audit_log_entry', value=audit_log_entry)
    return audit_log_entry

with DAG(
    dag_id='synthetic-generator-v2__synthetic_branch_merge_05_content_moderation_pipeline',
    default_args=default_args,
    description='Scan user-generated content, apply toxicity-based routing, and audit actions.',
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

    # audit_log needs to run regardless of which branch was taken.
    # In Airflow, if a branch is skipped, downstream tasks usually skip too.
    # We use trigger_rule='one_success' or 'none_failed_min_one_success' to allow merging.
    audit_log = PythonOperator(
        task_id='audit_log',
        python_callable=audit_log_func,
        trigger_rule='one_success',
    )

    # Define dependencies
    scan_csv >> toxicity_check
    toxicity_check >> [remove_and_flag_content, publish_content]
    remove_and_flag_content >> audit_log
    publish_content >> audit_log