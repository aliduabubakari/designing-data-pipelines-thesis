from datetime import datetime, timedelta
from airflow import DAG
from airflow.operators.python import PythonOperator, BranchPythonOperator
from airflow.operators.dummy import DummyOperator

# Default arguments for the DAG
default_args = {
    'owner': 'data_team',
    'depends_on_past': False,
    'email_on_failure': False,
    'email_on_retry': False,
    'retries': 2,
    'retry_delay': timedelta(minutes=5),
    'start_date': datetime(2024, 1, 1),
}

def scan_csv(**context):
    """Scan the CSV file of user-generated content."""
    import csv
    file_path = '/data/user_content.csv'
    scan_results = []
    with open(file_path, 'r') as f:
        reader = csv.DictReader(f)
        for row in reader:
            # Assume each row has 'id' and 'text'
            scan_results.append({
                'id': row['id'],
                'text': row['text'],
                'toxicity_score': float(row.get('toxicity_score', 0.0))  # mock field for demo
            })
    context['ti'].xcom_push(key='scan_results', value=scan_results)

def toxicity_check(**context):
    """Evaluate toxicity and choose the downstream moderation path."""
    scan_results = context['ti'].xcom_pull(key='scan_results', task_ids='scan_csv')
    toxic_content = []
    safe_content = []
    threshold = 0.7

    for item in scan_results:
        if item['toxicity_score'] >= threshold:
            toxic_content.append(item)
        else:
            safe_content.append(item)

    # Store both for downstream tasks
    context['ti'].xcom_push(key='toxic_content', value=toxic_content)
    context['ti'].xcom_push(key='safe_content', value=safe_content)

    # Branching decision: if any toxic content, go to removal; else, publish
    if toxic_content:
        return 'remove_and_flag_content'
    else:
        return 'publish_content'

def remove_and_flag_content(**context):
    """Remove toxic content and flag the associated account for review."""
    toxic_content = context['ti'].xcom_pull(key='toxic_content', task_ids='toxicity_check')
    # Simulate removal and flagging
    removal_action_results = {
        'removed_ids': [item['id'] for item in toxic_content],
        'flagged_accounts': [f"account_{item['id']}" for item in toxic_content],
        'action': 'removed_and_flagged'
    }
    context['ti'].xcom_push(key='removal_action_results', value=removal_action_results)

def publish_content(**context):
    """Publish safe content to the platform."""
    safe_content = context['ti'].xcom_pull(key='safe_content', task_ids='toxicity_check')
    publication_results = {
        'published_ids': [item['id'] for item in safe_content],
        'action': 'published'
    }
    context['ti'].xcom_push(key='publication_results', value=publication_results)

def audit_log(**context):
    """Write an audit-log entry for the moderation action."""
    # Pull from both possible paths; only one will have data
    removal_results = context['ti'].xcom_pull(key='removal_action_results', task_ids='remove_and_flag_content')
    publication_results = context['ti'].xcom_pull(key='publication_results', task_ids='publish_content')

    audit_log_entry = {
        'timestamp': datetime.utcnow().isoformat(),
        'removal': removal_results,
        'publication': publication_results
    }
    # In real use, write to a log system or DB
    print(f"Audit log entry: {audit_log_entry}")

# Define the DAG
with DAG(
    'content_moderation_pipeline',
    default_args=default_args,
    description='Scan user-generated content, apply toxicity-based routing, and log actions.',
    schedule_interval='@daily',
    catchup=False,
    tags=['content_moderation', 'branch_merge'],
) as dag:

    scan_csv_task = PythonOperator(
        task_id='scan_csv',
        python_callable=scan_csv,
    )

    toxicity_check_task = BranchPythonOperator(
        task_id='toxicity_check',
        python_callable=toxicity_check,
    )

    remove_and_flag_content_task = PythonOperator(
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
    )

    # Dummy task to merge branches if needed (not strictly required here but clarifies merge point)
    merge_task = DummyOperator(
        task_id='merge_branches',
    )

    # Set dependencies
    scan_csv_task >> toxicity_check_task
    toxicity_check_task >> [remove_and_flag_content_task, publish_content_task]
    remove_and_flag_content_task >> merge_task
    publish_content_task >> merge_task
    merge_task >> audit_log_task