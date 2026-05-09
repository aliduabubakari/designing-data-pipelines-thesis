from datetime import datetime, timedelta
from airflow import DAG
from airflow.operators.python import PythonOperator, BranchPythonOperator
from airflow.operators.empty import EmptyOperator

# Default arguments for the DAG
default_args = {
    'owner': 'content_moderation_team',
    'depends_on_past': False,
    'start_date': datetime(2024, 1, 1),
    'email_on_failure': False,
    'email_on_retry': False,
    'retries': 2,
    'retry_delay': timedelta(minutes=5),
}

def scan_csv_func(**kwargs):
    """Scans the CSV file of user-generated content."""
    file_path = '/data/user_content.csv'
    print(f"Scanning file: {file_path}")
    # Simulating scan results
    scan_results = {"content_id": "12345", "text": "Sample content", "toxicity_score": 0.85}
    kwargs['ti'].xcom_push(key='scan_results', value=scan_results)
    return scan_results

def toxicity_check_func(**kwargs):
    """Evaluates toxicity and chooses the downstream moderation path."""
    ti = kwargs['ti']
    scan_results = ti.xcom_pull(task_ids='scan_csv', key='scan_results')
    
    toxicity_threshold = 0.7
    toxicity_score = scan_results.get('toxicity_score', 0.0)
    
    print(f"Toxicity score: {toxicity_score} (Threshold: {toxicity_threshold})")
    
    if toxicity_score >= toxicity_threshold:
        print("Routing to: remove_and_flag_content")
        return 'remove_and_flag_content'
    else:
        print("Routing to: publish_content")
        return 'publish_content'

def remove_and_flag_content_func(**kwargs):
    """Removes toxic content and flags the associated account."""
    ti = kwargs['ti']
    scan_results = ti.xcom_pull(task_ids='scan_csv', key='scan_results')
    print(f"Removing toxic content for ID: {scan_results.get('content_id')}")
    removal_results = {"status": "removed", "flagged_account": True}
    ti.xcom_push(key='removal_action_results', value=removal_results)
    return removal_results

def publish_content_func(**kwargs):
    """Publishes safe content to the platform."""
    ti = kwargs['ti']
    scan_results = ti.xcom_pull(task_ids='scan_csv', key='scan_results')
    print(f"Publishing safe content for ID: {scan_results.get('content_id')}")
    publication_results = {"status": "published"}
    ti.xcom_push(key='publication_results', value=publication_results)
    return publication_results

def audit_log_func(**kwargs):
    """Writes an audit-log entry for the moderation action."""
    ti = kwargs['ti']
    # Pull results from whichever branch was executed
    removal_results = ti.xcom_pull(task_ids='remove_and_flag_content', key='removal_action_results')
    publication_results = ti.xcom_pull(task_ids='publish_content', key='publication_results')
    
    action_taken = removal_results if removal_results else publication_results
    print(f"Writing audit log: Action taken: {action_taken}")
    return "audit_log_entry_recorded"

with DAG(
    dag_id='synthetic-generator-v2__synthetic_branch_merge_05_content_moderation_pipeline',
    default_args=default_args,
    description='Scan user-generated content, apply toxicity-based routing, and audit results.',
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

    # Using trigger_rule='one_success' because in a branch/merge pattern, 
    # only one of the upstream tasks will succeed.
    audit_log = PythonOperator(
        task_id='audit_log',
        python_callable=audit_log_func,
        trigger_rule='one_success'
    )

    # Define dependencies
    scan_csv >> toxicity_check
    toxicity_check >> [remove_and_flag_content, publish_content]
    remove_and_flag_content >> audit_log
    publish_content >> audit_log