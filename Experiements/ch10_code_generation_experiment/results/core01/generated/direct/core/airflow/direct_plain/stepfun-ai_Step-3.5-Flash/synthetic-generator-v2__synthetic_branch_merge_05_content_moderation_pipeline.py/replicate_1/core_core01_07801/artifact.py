from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.utils.dates import days_ago
from datetime import timedelta

default_args = {
    'owner': 'airflow',
    'depends_on_past': False,
    'retries': 2,
    'retry_delay': timedelta(minutes=5),
}

def scan_csv_func(**context):
    """Scan the CSV file of user-generated content."""
    # In production: read from /data/user_content.csv
    # For demo: return sample data structure
    scan_results = {
        'file_path': '/data/user_content.csv',
        'records_processed': 0,
        'sample_content': []
    }
    context['ti'].xcom_push(key='scan_results', value=scan_results)
    return scan_results

def toxicity_check_func(**context):
    """Evaluate toxicity and choose downstream moderation path."""
    ti = context['ti']
    scan_results = ti.xcom_pull(task_ids='scan_csv', key='scan_results')
    
    # In production: apply ML model with threshold 0.7
    # For demo: simulate decision logic
    toxicity_score = 0.75  # Simulated score
    threshold = 0.7
    
    if toxicity_score >= threshold:
        routing_decision = 'remove_and_flag'
    else:
        routing_decision = 'publish'
    
    decision_data = {
        'toxicity_score': toxicity_score,
        'threshold': threshold,
        'decision': routing_decision,
        'scan_id': scan_results.get('scan_id', 'demo_scan_001')
    }
    ti.xcom_push(key='routing_decision', value=decision_data)
    return decision_data

def remove_and_flag_content_func(**context):
    """Remove toxic content and flag account for review."""
    ti = context['ti']
    scan_results = ti.xcom_pull(task_ids='scan_csv', key='scan_results')
    routing_decision = ti.xcom_pull(task_ids='toxicity_check', key='routing_decision')
    
    # In production: call moderation API, update database
    removal_results = {
        'action': 'removed_and_flagged',
        'content_ids': ['content_001', 'content_002'],
        'flagged_accounts': ['user_123', 'user_456'],
        'scan_id': scan_results.get('scan_id'),
        'toxicity_score': routing_decision.get('toxicity_score')
    }
    ti.xcom_push(key='removal_action_results', value=removal_results)
    return removal_results

def publish_content_func(**context):
    """Publish safe content to the platform."""
    ti = context['ti']
    scan_results = ti.xcom_pull(task_ids='scan_csv', key='scan_results')
    routing_decision = ti.xcom_pull(task_ids='toxicity_check', key='routing_decision')
    
    # In production: publish to content delivery network
    publication_results = {
        'action': 'published',
        'content_ids': ['content_003', 'content_004'],
        'published_at': context['execution_date'].isoformat(),
        'scan_id': scan_results.get('scan_id'),
        'toxicity_score': routing_decision.get('toxicity_score')
    }
    ti.xcom_push(key='publication_results', value=publication_results)
    return publication_results

def audit_log_func(**context):
    """Write audit-log entry for moderation action."""
    ti = context['ti']
    scan_results = ti.xcom_pull(task_ids='scan_csv', key='scan_results')
    removal_results = ti.xcom_pull(task_ids='remove_and_flag_content', key='removal_action_results')
    publication_results = ti.xcom_pull(task_ids='publish_content', key='publication_results')
    routing_decision = ti.xcom_pull(task_ids='toxicity_check', key='routing_decision')
    
    # In production: write to audit database or log system
    audit_entry = {
        'audit_timestamp': context['execution_date'].isoformat(),
        'pipeline_id': 'synthetic-generator-v2__synthetic_branch_merge_05_content_moderation_pipeline',
        'scan_id': scan_results.get('scan_id'),
        'toxicity_score': routing_decision.get('toxicity_score'),
        'threshold_used': routing_decision.get('threshold'),
        'final_decision': routing_decision.get('decision'),
        'removal_count': len(removal_results.get('content_ids', [])) if removal_results else 0,
        'publication_count': len(publication_results.get('content_ids', [])) if publication_results else 0,
        'flagged_accounts': removal_results.get('flagged_accounts', []) if removal_results else []
    }
    
    # Simulate audit write
    print(f"AUDIT LOG: {audit_entry}")
    return audit_entry

with DAG(
    'content_moderation_pipeline',
    schedule_interval='@daily',
    start_date=days_ago(1),
    catchup=False,
    default_args=default_args,
    tags=['content_moderation', 'branch_merge'],
    doc_md="""
    ## Content Moderation Pipeline
    Scans user-generated content, applies toxicity-based routing, and records audit logs.
    Topology: branch_merge (parallel branches after toxicity check).
    """
) as dag:

    scan_csv = PythonOperator(
        task_id='scan_csv',
        python_callable=scan_csv_func,
        provide_context=True,
    )

    toxicity_check = PythonOperator(
        task_id='toxicity_check',
        python_callable=toxicity_check_func,
        provide_context=True,
    )

    remove_and_flag_content = PythonOperator(
        task_id='remove_and_flag_content',
        python_callable=remove_and_flag_content_func,
        provide_context=True,
    )

    publish_content = PythonOperator(
        task_id='publish_content',
        python_callable=publish_content_func,
        provide_context=True,
    )

    audit_log = PythonOperator(
        task_id='audit_log',
        python_callable=audit_log_func,
        provide_context=True,
    )

    # Define dependencies
    scan_csv >> toxicity_check
    toxicity_check >> [remove_and_flag_content, publish_content]
    [remove_and_flag_content, publish_content] >> audit_log