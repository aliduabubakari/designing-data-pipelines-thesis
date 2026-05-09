from datetime import datetime, timedelta
from airflow import DAG
from airflow.operators.python import PythonOperator, BranchPythonOperator
from airflow.utils.trigger_rule import TriggerRule

default_args = {
    'owner': 'airflow',
    'depends_on_past': False,
    'retries': 2,
    'retry_delay': timedelta(minutes=5),
    'start_date': datetime(2024, 1, 1),
}

def scan_csv_func(**context):
    """Scan the CSV file of user-generated content."""
    # In production: read from /data/user_content.csv
    # Simulate scan results
    scan_results = [
        {'id': 1, 'content': 'Hello world', 'toxicity_score': 0.1},
        {'id': 2, 'content': 'Bad words here', 'toxicity_score': 0.8},
        {'id': 3, 'content': 'Nice post', 'toxicity_score': 0.3}
    ]
    context['ti'].xcom_push(key='scan_results', value=scan_results)
    return scan_results

def toxicity_check_func(**context):
    """Evaluate toxicity and choose downstream moderation path."""
    ti = context['ti']
    scan_results = ti.xcom_pull(task_ids='scan_csv', key='scan_results')
    
    # Calculate average toxicity (simplified)
    toxicity_scores = [item.get('toxicity_score', 0) for item in scan_results]
    avg_toxicity = sum(toxicity_scores) / len(toxicity_scores) if toxicity_scores else 0
    
    # Apply threshold (0.7 as noted in description)
    routing_decision = 'remove' if avg_toxicity >= 0.7 else 'publish'
    
    ti.xcom_push(key='routing_decision', value=routing_decision)
    ti.xcom_push(key='avg_toxicity', value=avg_toxicity)
    return routing_decision

def branch_on_toxicity(**context):
    """Branch based on toxicity decision."""
    ti = context['ti']
    routing_decision = ti.xcom_pull(task_ids='toxicity_check', key='routing_decision')
    
    if routing_decision == 'remove':
        return 'remove_and_flag_content'
    else:
        return 'publish_content'

def remove_and_flag_content_func(**context):
    """Remove toxic content and flag account for review."""
    ti = context['ti']
    scan_results = ti.xcom_pull(task_ids='scan_csv', key='scan_results')
    routing_decision = ti.xcom_pull(task_ids='toxicity_check', key='routing_decision')
    
    # Filter toxic items
    removed_items = [item for item in scan_results if item.get('toxicity_score', 0) >= 0.7]
    flagged_accounts = list(set([item.get('account_id', 'unknown') for item in removed_items]))
    
    removal_action_results = {
        'removed_count': len(removed_items),
        'flagged_accounts': flagged_accounts,
        'action': 'removed_and_flagged'
    }
    
    ti.xcom_push(key='removal_action_results', value=removal_action_results)
    return removal_action_results

def publish_content_func(**context):
    """Publish safe content to the platform."""
    ti = context['ti']
    scan_results = ti.xcom_pull(task_ids='scan_csv', key='scan_results')
    routing_decision = ti.xcom_pull(task_ids='toxicity_check', key='routing_decision')
    
    # Filter safe items
    safe_items = [item for item in scan_results if item.get('toxicity_score', 0) < 0.7]
    
    publication_results = {
        'published_count': len(safe_items),
        'published_ids': [item['id'] for item in safe_items if 'id' in item],
        'action': 'published'
    }
    
    ti.xcom_push(key='publication_results', value=publication_results)
    return publication_results

def audit_log_func(**context):
    """Write an audit-log entry for the moderation action."""
    ti = context['ti']
    routing_decision = ti.xcom_pull(task_ids='toxicity_check', key='routing_decision')
    
    # Pull results from whichever branch executed
    removal_action_results = ti.xcom_pull(task_ids='remove_and_flag_content', key='removal_action_results')
    publication_results = ti.xcom_pull(task_ids='publish_content', key='publication_results')
    
    # Determine which results are available
    action_results = removal_action_results if removal_action_results else publication_results
    
    audit_log_entry = {
        'timestamp': datetime.utcnow().isoformat(),
        'pipeline': 'content_moderation_pipeline',
        'decision': routing_decision,
        'results': action_results,
        'audit_type': 'moderation_action'
    }
    
    # In production: write to audit sink (database, log file, etc.)
    print(f"AUDIT LOG: {audit_log_entry}")
    
    ti.xcom_push(key='audit_log_entry', value=audit_log_entry)
    return audit_log_entry

with DAG(
    'content_moderation_pipeline',
    default_args=default_args,
    schedule_interval='0 0 * * *',  # @daily
    catchup=False,
    description='Content Moderation Pipeline with toxicity-based routing',
    tags=['content_moderation', 'branch_merge'],
) as dag:
    
    scan_csv = PythonOperator(
        task_id='scan_csv',
        python_callable=scan_csv_func,
        retries=2,
        retry_delay=timedelta(minutes=5),
    )
    
    toxicity_check = PythonOperator(
        task_id='toxicity_check',
        python_callable=toxicity_check_func,
        retries=2,
        retry_delay=timedelta(minutes=5),
    )
    
    branch_task = BranchPythonOperator(
        task_id='branch_on_toxicity',
        python_callable=branch_on_toxicity,
    )
    
    remove_and_flag_content = PythonOperator(
        task_id='remove_and_flag_content',
        python_callable=remove_and_flag_content_func,
        retries=2,
        retry_delay=timedelta(minutes=5),
    )
    
    publish_content = PythonOperator(
        task_id='publish_content',
        python_callable=publish_content_func,
        retries=2,
        retry_delay=timedelta(minutes=5),
    )
    
    audit_log = PythonOperator(
        task_id='audit_log',
        python_callable=audit_log_func,
        retries=2,
        retry_delay=timedelta(minutes=5),
        trigger_rule=TriggerRule.NONE_FAILED_MIN_ONE_SUCCESS,
    )
    
    # Define dependencies
    scan_csv >> toxicity_check >> branch_task
    branch_task >> [remove_and_flag_content, publish_content] >> audit_log