"""
Content Moderation Pipeline

Scans user-generated content, applies toxicity-based routing decision,
and either removes/flags or publishes content, recording an audit log.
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

# Toxicity threshold for content moderation
TOXICITY_THRESHOLD = 0.7


def scan_csv(**context):
    """
    Scan the CSV file of user-generated content.
    
    Reads content from /data/user_content.csv and produces scan_results.
    """
    csv_path = '/data/user_content.csv'
    
    # Placeholder implementation for CSV scanning
    # In production, this would read and parse the CSV file
    scan_results = {
        'file_path': csv_path,
        'content_scanned': True,
        'toxicity_score': 0.5,  # Placeholder score for demonstration
        'content_id': 'sample_content_001',
        'user_id': 'user_001',
    }
    
    context['ti'].xcom_push(key='scan_results', value=scan_results)
    return scan_results


def toxicity_check(**context):
    """
    Evaluate toxicity and choose the downstream moderation path.
    
    Returns the task_id of the next task to execute based on toxicity score.
    """
    ti = context['ti']
    scan_results = ti.xcom_pull(task_ids='scan_csv', key='scan_results')
    
    # Get toxicity score from scan results
    toxicity_score = scan_results.get('toxicity_score', 0.0)
    
    # Store routing decision in XCom
    routing_decision = {
        'toxicity_score': toxicity_score,
        'threshold': TOXICITY_THRESHOLD,
        'decision': 'remove' if toxicity_score >= TOXICITY_THRESHOLD else 'publish'
    }
    ti.xcom_push(key='routing_decision', value=routing_decision)
    
    # Branch based on toxicity threshold
    if toxicity_score >= TOXICITY_THRESHOLD:
        return 'remove_and_flag_content'
    else:
        return 'publish_content'


def remove_and_flag_content(**context):
    """
    Remove toxic content and flag the associated account for review.
    """
    ti = context['ti']
    scan_results = ti.xcom_pull(task_ids='scan_csv', key='scan_results')
    
    # Placeholder implementation for content removal and account flagging
    removal_action_results = {
        'content_removed': True,
        'account_flagged': True,
        'content_id': scan_results.get('content_id'),
        'user_id': scan_results.get('user_id'),
        'action_timestamp': datetime.now().isoformat(),
    }
    
    ti.xcom_push(key='removal_action_results', value=removal_action_results)
    return removal_action_results


def publish_content(**context):
    """
    Publish safe content to the platform.
    """
    ti = context['ti']
    scan_results = ti.xcom_pull(task_ids='scan_csv', key='scan_results')
    
    # Placeholder implementation for content publication
    publication_results = {
        'content_published': True,
        'content_id': scan_results.get('content_id'),
        'user_id': scan_results.get('user_id'),
        'publication_timestamp': datetime.now().isoformat(),
    }
    
    ti.xcom_push(key='publication_results', value=publication_results)
    return publication_results


def audit_log(**context):
    """
    Write an audit-log entry for the moderation action.
    
    Consolidates results from either removal or publication branch.
    """
    ti = context['ti']
    
    # Pull from both branches (one will be None due to branching)
    removal_action_results = ti.xcom_pull(
        task_ids='remove_and_flag_content',
        key='removal_action_results'
    )
    publication_results = ti.xcom_pull(
        task_ids='publish_content',
        key='publication_results'
    )
    routing_decision = ti.xcom_pull(
        task_ids='toxicity_check',
        key='routing_decision'
    )
    
    # Determine which action was taken
    if removal_action_results:
        action_taken = 'removal_and_flag'
        action_results = removal_action_results
    else:
        action_taken = 'publication'
        action_results = publication_results
    
    # Create audit log entry
    audit_log_entry = {
        'action_taken': action_taken,
        'action_results': action_results,
        'routing_decision': routing_decision,
        'audit_timestamp': datetime.now().isoformat(),
    }
    
    ti.xcom_push(key='audit_log_entry', value=audit_log_entry)
    return audit_log_entry


# Define the DAG
with DAG(
    dag_id='content_moderation_pipeline',
    default_args=default_args,
    schedule_interval='@daily',
    start_date=datetime(2024, 1, 1),
    catchup=False,
    description='Scan user-generated content, apply toxicity-based routing, '
                'and record audit log for moderation actions.',
) as dag:
    
    # Task 1: Scan CSV file
    scan_csv_task = PythonOperator(
        task_id='scan_csv',
        python_callable=scan_csv,
    )
    
    # Task 2: Toxicity check with branching
    toxicity_check_task = BranchPythonOperator(
        task_id='toxicity_check',
        python_callable=toxicity_check,
    )
    
    # Task 3: Remove and flag content (toxic branch)
    remove_and_flag_content_task = PythonOperator(
        task_id='remove_and_flag_content',
        python_callable=remove_and_flag_content,
    )
    
    # Task 4: Publish content (safe branch)
    publish_content_task = PythonOperator(
        task_id='publish_content',
        python_callable=publish_content,
    )
    
    # Task 5: Audit log (merge point)
    audit_log_task = PythonOperator(
        task_id='audit_log',
        python_callable=audit_log,
        trigger_rule=TriggerRule.NONE_FAILED_MIN_ONE_SUCCESS,
    )
    
    # Define task dependencies
    # scan_csv -> toxicity_check -> [remove_and_flag_content | publish_content] -> audit_log
    scan_csv_task >> toxicity_check_task
    toxicity_check_task >> [remove_and_flag_content_task, publish_content_task]
    [remove_and_flag_content_task, publish_content_task] >> audit_log_task