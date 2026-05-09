"""
Content Moderation Pipeline

Scans user-generated content, applies toxicity-based routing decision,
and records audit log for moderation actions.
"""

from datetime import datetime, timedelta
from airflow import DAG
from airflow.operators.python import PythonOperator, BranchPythonOperator
from airflow.utils.trigger_rule import TriggerRule

# Default arguments for all tasks
default_args = {
    'owner': 'airflow',
    'retries': 2,
    'retry_delay': timedelta(minutes=5),
}

# Constants
TOXICITY_THRESHOLD = 0.7
CSV_FILE_PATH = '/data/user_content.csv'


def scan_csv(**context):
    """
    Scan the CSV file of user-generated content.
    
    Returns scan results with content items for downstream processing.
    """
    import pandas as pd
    
    # Read CSV file
    try:
        df = pd.read_csv(CSV_FILE_PATH)
    except FileNotFoundError:
        df = pd.DataFrame()
    
    scan_results = {
        'file_path': CSV_FILE_PATH,
        'total_records': len(df),
        'content_items': df.to_dict('records') if len(df) > 0 else [],
        'scan_timestamp': datetime.now().isoformat()
    }
    
    context['ti'].xcom_push(key='scan_results', value=scan_results)
    return scan_results


def toxicity_check(**context):
    """
    Evaluate toxicity and choose the downstream moderation path.
    
    Returns task_id of the next task to execute based on toxicity assessment.
    """
    ti = context['ti']
    scan_results = ti.xcom_pull(key='scan_results', task_ids='scan_csv')
    
    content_items = scan_results.get('content_items', [])
    
    # Determine if any content exceeds toxicity threshold
    # In production, this would use an actual toxicity scoring model
    has_toxic_content = False
    max_toxicity = 0.0
    
    for item in content_items:
        toxicity_score = item.get('toxicity_score', 0.0)
        max_toxicity = max(max_toxicity, toxicity_score)
        if toxicity_score >= TOXICITY_THRESHOLD:
            has_toxic_content = True
    
    routing_decision = {
        'has_toxic_content': has_toxic_content,
        'max_toxicity_score': max_toxicity,
        'threshold': TOXICITY_THRESHOLD,
        'decision_timestamp': datetime.now().isoformat()
    }
    ti.xcom_push(key='routing_decision', value=routing_decision)
    
    if has_toxic_content:
        return 'remove_and_flag_content'
    else:
        return 'publish_content'


def remove_and_flag_content(**context):
    """
    Remove toxic content and flag the associated account for review.
    
    Processes content items that exceed toxicity threshold.
    """
    ti = context['ti']
    scan_results = ti.xcom_pull(key='scan_results', task_ids='scan_csv')
    routing_decision = ti.xcom_pull(key='routing_decision', task_ids='toxicity_check')
    
    content_items = scan_results.get('content_items', [])
    
    removal_action_results = {
        'action': 'remove_and_flag',
        'items_reviewed': len(content_items),
        'threshold_used': routing_decision.get('threshold', TOXICITY_THRESHOLD),
        'status': 'completed',
        'processed_timestamp': datetime.now().isoformat()
    }
    
    ti.xcom_push(key='removal_action_results', value=removal_action_results)
    return removal_action_results


def publish_content(**context):
    """
    Publish safe content to the platform.
    
    Processes content items that passed toxicity check.
    """
    ti = context['ti']
    scan_results = ti.xcom_pull(key='scan_results', task_ids='scan_csv')
    routing_decision = ti.xcom_pull(key='routing_decision', task_ids='toxicity_check')
    
    content_items = scan_results.get('content_items', [])
    
    publication_results = {
        'action': 'publish',
        'items_published': len(content_items),
        'threshold_used': routing_decision.get('threshold', TOXICITY_THRESHOLD),
        'status': 'completed',
        'processed_timestamp': datetime.now().isoformat()
    }
    
    ti.xcom_push(key='publication_results', value=publication_results)
    return publication_results


def audit_log(**context):
    """
    Write an audit-log entry for the moderation action.
    
    Records the action taken (removal or publication) for compliance.
    """
    ti = context['ti']
    
    removal_results = ti.xcom_pull(
        key='removal_action_results',
        task_ids='remove_and_flag_content'
    )
    publication_results = ti.xcom_pull(
        key='publication_results',
        task_ids='publish_content'
    )
    
    if removal_results:
        action_taken = 'removal_and_flag'
        action_results = removal_results
    else:
        action_taken = 'publication'
        action_results = publication_results
    
    audit_log_entry = {
        'action_taken': action_taken,
        'action_results': action_results,
        'audit_timestamp': datetime.now().isoformat(),
        'pipeline_run_id': context.get('run_id', 'unknown'),
        'status': 'logged'
    }
    
    ti.xcom_push(key='audit_log_entry', value=audit_log_entry)
    return audit_log_entry


with DAG(
    dag_id='content_moderation_pipeline',
    default_args=default_args,
    description='Scan user-generated content, apply toxicity-based routing, '
                'and record audit log for moderation actions',
    schedule_interval='@daily',
    start_date=datetime(2024, 1, 1),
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
        trigger_rule=TriggerRule.NONE_FAILED_MIN_ONE_SUCCESS,
    )
    
    scan_csv_task >> toxicity_check_task
    toxicity_check_task >> [remove_and_flag_content_task, publish_content_task]
    [remove_and_flag_content_task, publish_content_task] >> audit_log_task