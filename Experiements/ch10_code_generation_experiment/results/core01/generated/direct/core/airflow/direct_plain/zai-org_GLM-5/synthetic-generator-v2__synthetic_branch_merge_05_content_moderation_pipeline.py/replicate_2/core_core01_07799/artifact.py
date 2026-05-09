"""
Content Moderation Pipeline

Scans user-generated content, applies toxicity-based routing decision,
and either removes/flags or publishes content, recording an audit log.
"""

from datetime import datetime, timedelta
from typing import Dict, Any, List, Optional

from airflow import DAG
from airflow.operators.python import PythonOperator, BranchPythonOperator


# Default arguments for the DAG
default_args = {
    'owner': 'content_moderation',
    'retries': 2,
    'retry_delay': timedelta(minutes=5),
}


def scan_csv(**context) -> Dict[str, Any]:
    """
    Scan the CSV file of user-generated content.
    Returns scan_results containing content data.
    """
    import csv
    import os
    
    file_path = '/data/user_content.csv'
    
    # Check if file exists
    if not os.path.exists(file_path):
        raise FileNotFoundError(f"Content file not found: {file_path}")
    
    scan_results = {
        'file_path': file_path,
        'records': [],
        'scan_timestamp': datetime.now().isoformat(),
    }
    
    # Read and scan the CSV file
    with open(file_path, 'r', encoding='utf-8') as f:
        reader = csv.DictReader(f)
        for row in reader:
            scan_results['records'].append(dict(row))
    
    scan_results['record_count'] = len(scan_results['records'])
    
    # Push results to XCom for downstream tasks
    context['ti'].xcom_push(key='scan_results', value=scan_results)
    
    return scan_results


def toxicity_check(**context) -> str:
    """
    Evaluate toxicity and choose the downstream moderation path.
    Returns the task_id of the next task to execute based on toxicity threshold.
    """
    ti = context['ti']
    scan_results = ti.xcom_pull(key='scan_results', task_ids='scan_csv')
    
    if scan_results is None:
        raise ValueError("No scan_results received from scan_csv task")
    
    # Toxicity threshold for content moderation
    TOXICITY_THRESHOLD = 0.7
    
    # Calculate average toxicity score from scan results
    # In production, this would use an actual ML toxicity model
    total_toxicity = 0.0
    record_count = 0
    
    records = scan_results.get('records', [])
    for record in records:
        # Extract or simulate toxicity scoring
        # In production, call actual toxicity detection model
        toxicity_score = float(record.get('toxicity_score', 0.0))
        total_toxicity += toxicity_score
        record_count += 1
    
    avg_toxicity = total_toxicity / record_count if record_count > 0 else 0.0
    
    routing_decision = {
        'avg_toxicity': avg_toxicity,
        'threshold': TOXICITY_THRESHOLD,
        'decision': 'remove' if avg_toxicity >= TOXICITY_THRESHOLD else 'publish',
        'record_count': record_count,
        'timestamp': datetime.now().isoformat(),
    }
    
    ti.xcom_push(key='routing_decision', value=routing_decision)
    
    # Return the task_id for the next task to execute (branching logic)
    if avg_toxicity >= TOXICITY_THRESHOLD:
        return 'remove_and_flag_content'
    else:
        return 'publish_content'


def remove_and_flag_content(**context) -> Dict[str, Any]:
    """
    Remove toxic content and flag the associated account for review.
    """
    ti = context['ti']
    scan_results = ti.xcom_pull(key='scan_results', task_ids='scan_csv')
    
    if scan_results is None:
        raise ValueError("No scan_results received from scan_csv task")
    
    removal_action_results = {
        'action': 'remove_and_flag',
        'source_file': scan_results.get('file_path'),
        'records_processed': scan_results.get('record_count', 0),
        'flagged_accounts': [],
        'removed_content': [],
        'action_timestamp': datetime.now().isoformat(),
    }
    
    # Process each record for removal and account flagging
    for record in scan_results.get('records', []):
        # Flag account for review
        account_id = record.get('account_id', record.get('user_id', 'unknown'))
        removal_action_results['flagged_accounts'].append(account_id)
        
        # Mark content for removal
        content_id = record.get('content_id', record.get('id', 'unknown'))
        removal_action_results['removed_content'].append(content_id)
    
    ti.xcom_push(key='removal_action_results', value=removal_action_results)
    
    return removal_action_results


def publish_content(**context) -> Dict[str, Any]:
    """
    Publish safe content to the platform.
    """
    ti = context['ti']
    scan_results = ti.xcom_pull(key='scan_results', task_ids='scan_csv')
    
    if scan_results is None:
        raise ValueError("No scan_results received from scan_csv task")
    
    publication_results = {
        'action': 'publish',
        'source_file': scan_results.get('file_path'),
        'records_processed': scan_results.get('record_count', 0),
        'published_content': [],
        'publication_timestamp': datetime.now().isoformat(),
    }
    
    # Process each record for publication
    for record in scan_results.get('records', []):
        content_id = record.get('content_id', record.get('id', 'unknown'))
        publication_results['published_content'].append(content_id)
    
    ti.xcom_push(key='publication_results', value=publication_results)
    
    return publication_results


def audit_log(**context) -> Dict[str, Any]:
    """
    Write an audit-log entry for the moderation action.
    Merges results from both possible upstream branches.
    """
    ti = context['ti']
    
    # Pull results from both possible upstream tasks (only one will have data)
    removal_results = ti.xcom_pull(
        key='removal_action_results',
        task_ids='remove_and_flag_content'
    )
    publication_results = ti.xcom_pull(
        key='publication_results',
        task_ids='publish_content'
    )
    routing_decision = ti.xcom_pull(key='routing_decision', task_ids='toxicity_check')
    
    audit_log_entry = {
        'audit_timestamp': datetime.now().isoformat(),
        'routing_decision': routing_decision,
        'removal_action_results': removal_results,
        'publication_results': publication_results,
        'status': 'completed',
    }
    
    # Determine which action was taken based on available results
    if removal_results:
        audit_log_entry['action_taken'] = 'content_removed_and_flagged'
        audit_log_entry['affected_items'] = removal_results.get('removed_content', [])
        audit_log_entry['flagged_accounts'] = removal_results.get('flagged_accounts', [])
    elif publication_results:
        audit_log_entry['action_taken'] = 'content_published'
        audit_log_entry['affected_items'] = publication_results.get('published_content', [])
    else:
        audit_log_entry['action_taken'] = 'unknown'
        audit_log_entry['affected_items'] = []
    
    ti.xcom_push(key='audit_log_entry', value=audit_log_entry)
    
    # In production, write to audit log sink (database, log service, or file)
    # Placeholder for actual audit log persistence
    print(f"Audit Log Entry: {audit_log_entry}")
    
    return audit_log_entry


with DAG(
    dag_id='content_moderation_pipeline',
    default_args=default_args,
    description='Scan user-generated content, apply toxicity-based routing, and record audit log',
    schedule_interval='@daily',
    start_date=datetime(2024, 1, 1),
    catchup=False,
    tags=['content_moderation', 'branch_merge', 'batch'],
) as dag:
    
    # Task 1: Scan CSV file for user-generated content
    scan_csv_task = PythonOperator(
        task_id='scan_csv',
        python_callable=scan_csv,
    )
    
    # Task 2: Toxicity check with branching logic
    toxicity_check_task = BranchPythonOperator(
        task_id='toxicity_check',
        python_callable=toxicity_check,
    )
    
    # Task 3: Remove and flag content (branch for toxic content)
    remove_and_flag_content_task = PythonOperator(
        task_id='remove_and_flag_content',
        python_callable=remove_and_flag_content,
    )
    
    # Task 4: Publish content (branch for safe content)
    publish_content_task = PythonOperator(
        task_id='publish_content',
        python_callable=publish_content,
    )
    
    # Task 5: Audit log (merge point for both branches)
    audit_log_task = PythonOperator(
        task_id='audit_log',
        python_callable=audit_log,
        trigger_rule='none_failed_min_one_success',
    )
    
    # Define explicit dependencies for branch-merge pattern
    scan_csv_task >> toxicity_check_task
    toxicity_check_task >> [remove_and_flag_content_task, publish_content_task]
    [remove_and_flag_content_task, publish_content_task] >> audit_log_task