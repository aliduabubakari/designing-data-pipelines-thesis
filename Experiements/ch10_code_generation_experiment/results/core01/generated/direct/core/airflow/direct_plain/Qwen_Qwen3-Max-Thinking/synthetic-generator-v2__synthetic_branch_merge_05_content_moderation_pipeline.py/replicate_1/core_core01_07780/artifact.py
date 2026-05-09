from datetime import datetime, timedelta
from airflow import DAG
from airflow.operators.python import PythonOperator, BranchPythonOperator
from airflow.operators.dummy import DummyOperator

# Default arguments for the DAG
default_args = {
    'owner': 'content_moderation_team',
    'retries': 2,
    'retry_delay': timedelta(minutes=5),
    'start_date': datetime(2024, 1, 1),
}

def scan_csv_callable(**context):
    """Scan the CSV file of user-generated content."""
    # Simulate reading and scanning
    import csv
    scan_results = []
    try:
        with open('/data/user_content.csv', 'r') as f:
            reader = csv.DictReader(f)
            for row in reader:
                # Assume each row has 'id' and 'text'
                scan_results.append({
                    'id': row['id'],
                    'text': row['text'],
                    'toxicity_score': float(row.get('toxicity_score', 0.0))  # placeholder if precomputed
                })
    except FileNotFoundError:
        # In real use, this might raise or handle gracefully
        scan_results = []
    context['ti'].xcom_push(key='scan_results', value=scan_results)
    return 'toxicity_check'

def toxicity_check_callable(**context):
    """Evaluate toxicity and choose the downstream moderation path."""
    scan_results = context['ti'].xcom_pull(task_ids='scan_csv', key='scan_results')
    toxic_content = []
    safe_content = []
    threshold = 0.7

    for item in scan_results:
        # If toxicity_score is not precomputed, a real model would be called here
        if item.get('toxicity_score', 0.0) >= threshold:
            toxic_content.append(item)
        else:
            safe_content.append(item)

    # Store both for downstream tasks
    context['ti'].xcom_push(key='toxic_content', value=toxic_content)
    context['ti'].xcom_push(key='safe_content', value=safe_content)

    # Branching decision: if any toxic content, go to remove_and_flag_content; else, go to publish_content
    if toxic_content:
        return 'remove_and_flag_content'
    else:
        return 'publish_content'

def remove_and_flag_content_callable(**context):
    """Remove toxic content and flag the associated account for review."""
    toxic_content = context['ti'].xcom_pull(task_ids='toxicity_check', key='toxic_content')
    # Simulate removal and flagging
    removal_action_results = {
        'removed_count': len(toxic_content),
        'flagged_accounts': [item['id'] for item in toxic_content],
        'action': 'removed_and_flagged'
    }
    context['ti'].xcom_push(key='removal_action_results', value=removal_action_results)

def publish_content_callable(**context):
    """Publish safe content to the platform."""
    safe_content = context['ti'].xcom_pull(task_ids='toxicity_check', key='safe_content')
    # Simulate publishing
    publication_results = {
        'published_count': len(safe_content),
        'published_ids': [item['id'] for item in safe_content],
        'action': 'published'
    }
    context['ti'].xcom_push(key='publication_results', value=publication_results)

def audit_log_callable(**context):
    """Write an audit-log entry for the moderation action."""
    # Pull results from both possible paths; only one will have data
    removal_results = context['ti'].xcom_pull(task_ids='remove_and_flag_content', key='removal_action_results')
    publication_results = context['ti'].xcom_pull(task_ids='publish_content', key='publication_results')
    
    audit_log_entry = {
        'timestamp': context['ts'],
        'removal': removal_results or {},
        'publication': publication_results or {}
    }
    # In real use, this would write to a log file, DB, or external system
    print(f"Audit log entry: {audit_log_entry}")
    return audit_log_entry

with DAG(
    'content_moderation_pipeline',
    default_args=default_args,
    description='Scan user-generated content, apply toxicity-based routing, and log actions.',
    schedule_interval='@daily',
    catchup=False,
    tags=['content_moderation', 'branch_merge'],
) as dag:

    scan_csv = PythonOperator(
        task_id='scan_csv',
        python_callable=scan_csv_callable,
    )

    toxicity_check = BranchPythonOperator(
        task_id='toxicity_check',
        python_callable=toxicity_check_callable,
    )

    remove_and_flag_content = PythonOperator(
        task_id='remove_and_flag_content',
        python_callable=remove_and_flag_content_callable,
    )

    publish_content = PythonOperator(
        task_id='publish_content',
        python_callable=publish_content_callable,
    )

    # Dummy operator to merge branches before audit log
    merge_branch = DummyOperator(
        task_id='merge_branch',
        trigger_rule='none_failed_or_skipped',
    )

    audit_log = PythonOperator(
        task_id='audit_log',
        python_callable=audit_log_callable,
    )

    # Set dependencies
    scan_csv >> toxicity_check
    toxicity_check >> [remove_and_flag_content, publish_content]
    remove_and_flag_content >> merge_branch
    publish_content >> merge_branch
    merge_branch >> audit_log