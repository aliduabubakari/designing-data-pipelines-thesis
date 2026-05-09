from datetime import datetime, timedelta
from airflow import DAG
from airflow.operators.python import PythonOperator, BranchPythonOperator
from airflow.utils.task_group import TaskGroup

default_args = {
    'owner': 'airflow',
    'depends_on_past': False,
    'start_date': datetime(2024, 1, 1),
    'retries': 2,
    'retry_delay': timedelta(minutes=5),
    'email_on_failure': False,
    'email_on_retry': False,
}

def scan_csv():
    """Scan the CSV file of user-generated content."""
    import pandas as pd
    file_path = '/data/user_content.csv'
    try:
        df = pd.read_csv(file_path)
        scan_results = df.to_dict('records')
        print(f"Scanned {len(scan_results)} records from {file_path}")
        return scan_results
    except Exception as e:
        print(f"Error scanning CSV: {e}")
        raise

def toxicity_check(**context):
    """Evaluate toxicity and choose the downstream moderation path."""
    scan_results = context['task_instance'].xcom_pull(task_ids='scan_csv')
    toxicity_threshold = 0.7
    routing_decision = []
    for record in scan_results:
        toxicity_score = record.get('toxicity_score', 0.0)
        if toxicity_score >= toxicity_threshold:
            routing_decision.append('remove_and_flag_content')
        else:
            routing_decision.append('publish_content')
    if all(d == 'remove_and_flag_content' for d in routing_decision):
        return 'remove_and_flag_content'
    elif all(d == 'publish_content' for d in routing_decision):
        return 'publish_content'
    else:
        return ['remove_and_flag_content', 'publish_content']

def remove_and_flag_content(**context):
    """Remove toxic content and flag the associated account for review."""
    scan_results = context['task_instance'].xcom_pull(task_ids='scan_csv')
    removal_action_results = []
    for record in scan_results:
        toxicity_score = record.get('toxicity_score', 0.0)
        if toxicity_score >= 0.7:
            removal_action_results.append({
                'content_id': record.get('content_id'),
                'action': 'removed',
                'account_flagged': True
            })
    print(f"Removed and flagged {len(removal_action_results)} items.")
    return removal_action_results

def publish_content(**context):
    """Publish safe content to the platform."""
    scan_results = context['task_instance'].xcom_pull(task_ids='scan_csv')
    publication_results = []
    for record in scan_results:
        toxicity_score = record.get('toxicity_score', 0.0)
        if toxicity_score < 0.7:
            publication_results.append({
                'content_id': record.get('content_id'),
                'action': 'published',
                'status': 'live'
            })
    print(f"Published {len(publication_results)} items.")
    return publication_results

def audit_log(**context):
    """Write an audit-log entry for the moderation action."""
    ti = context['task_instance']
    removal_results = ti.xcom_pull(task_ids='remove_and_flag_content', key='return_value')
    publication_results = ti.xcom_pull(task_ids='publish_content', key='return_value')
    audit_log_entry = {
        'timestamp': datetime.now().isoformat(),
        'removals': len(removal_results) if removal_results else 0,
        'publications': len(publication_results) if publication_results else 0,
        'total_actions': (len(removal_results) if removal_results else 0) + (len(publication_results) if publication_results else 0)
    }
    print(f"Audit log entry: {audit_log_entry}")
    return audit_log_entry

with DAG(
    dag_id='content_moderation_pipeline',
    default_args=default_args,
    description='Scan user-generated content, apply toxicity-based routing, and log audit.',
    schedule_interval='@daily',
    catchup=False,
    tags=['content_moderation', 'batch', 'branch_merge'],
) as dag:

    scan_csv_task = PythonOperator(
        task_id='scan_csv',
        python_callable=scan_csv,
        retries=2,
        retry_delay=timedelta(minutes=5),
    )

    toxicity_check_task = BranchPythonOperator(
        task_id='toxicity_check',
        python_callable=toxicity_check,
        provide_context=True,
        retries=2,
        retry_delay=timedelta(minutes=5),
    )

    remove_and_flag_content_task = PythonOperator(
        task_id='remove_and_flag_content',
        python_callable=remove_and_flag_content,
        provide_context=True,
        retries=2,
        retry_delay=timedelta(minutes=5),
    )

    publish_content_task = PythonOperator(
        task_id='publish_content',
        python_callable=publish_content,
        provide_context=True,
        retries=2,
        retry_delay=timedelta(minutes=5),
    )

    audit_log_task = PythonOperator(
        task_id='audit_log',
        python_callable=audit_log,
        provide_context=True,
        retries=2,
        retry_delay=timedelta(minutes=5),
    )

    scan_csv_task >> toxicity_check_task
    toxicity_check_task >> remove_and_flag_content_task
    toxicity_check_task >> publish_content_task
    remove_and_flag_content_task >> audit_log_task
    publish_content_task >> audit_log_task