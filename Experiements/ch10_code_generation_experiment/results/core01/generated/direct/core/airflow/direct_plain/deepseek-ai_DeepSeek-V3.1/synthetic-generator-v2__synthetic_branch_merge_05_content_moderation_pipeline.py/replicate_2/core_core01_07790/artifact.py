from datetime import datetime, timedelta
from airflow import DAG
from airflow.operators.python import PythonOperator, BranchPythonOperator
from airflow.utils.trigger_rule import TriggerRule

default_args = {
    'owner': 'airflow',
    'depends_on_past': False,
    'start_date': datetime(2024, 1, 1),
    'retries': 2,
    'retry_delay': timedelta(minutes=5),
}

def scan_csv(**kwargs):
    # Placeholder implementation for scanning CSV file
    # In production, this would read and process /data/user_content.csv
    scan_results = {"content": "scanned_content_data"}
    return scan_results

def toxicity_check(**kwargs):
    ti = kwargs['ti']
    scan_results = ti.xcom_pull(task_ids='scan_csv')
    
    # Placeholder toxicity evaluation with threshold 0.7
    toxicity_score = 0.6  # Example score - would come from actual model
    
    if toxicity_score > 0.7:
        return 'remove_and_flag_content'
    else:
        return 'publish_content'

def remove_and_flag_content(**kwargs):
    ti = kwargs['ti']
    scan_results = ti.xcom_pull(task_ids='scan_csv')
    
    # Placeholder implementation for content removal and flagging
    removal_action_results = {"status": "removed", "flagged": True}
    return removal_action_results

def publish_content(**kwargs):
    ti = kwargs['ti']
    scan_results = ti.xcom_pull(task_ids='scan_csv')
    
    # Placeholder implementation for content publication
    publication_results = {"status": "published"}
    return publication_results

def audit_log(**kwargs):
    ti = kwargs['ti']
    
    # Get results from both possible branches
    removal_results = ti.xcom_pull(task_ids='remove_and_flag_content')
    publication_results = ti.xcom_pull(task_ids='publish_content')
    
    # Determine which action was taken
    if removal_results:
        action_data = removal_results
        action_type = "removal"
    else:
        action_data = publication_results
        action_type = "publication"
    
    # Create audit log entry
    audit_log_entry = {
        "timestamp": datetime.now().isoformat(),
        "action_type": action_type,
        "action_data": action_data
    }
    
    return audit_log_entry

with DAG(
    'content_moderation_pipeline',
    default_args=default_args,
    description='Content moderation pipeline with toxicity-based routing',
    schedule_interval='@daily',
    catchup=False,
    tags=['content_moderation'],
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
        retries=2,
        retry_delay=timedelta(minutes=5),
    )

    remove_and_flag_content_task = PythonOperator(
        task_id='remove_and_flag_content',
        python_callable=remove_and_flag_content,
        retries=2,
        retry_delay=timedelta(minutes=5),
    )

    publish_content_task = PythonOperator(
        task_id='publish_content',
        python_callable=publish_content,
        retries=2,
        retry_delay=timedelta(minutes=5),
    )

    audit_log_task = PythonOperator(
        task_id='audit_log',
        python_callable=audit_log,
        trigger_rule=TriggerRule.ONE_SUCCESS,
        retries=2,
        retry_delay=timedelta(minutes=5),
    )

    # Set up dependencies
    scan_csv_task >> toxicity_check_task
    toxicity_check_task >> remove_and_flag_content_task
    toxicity_check_task >> publish_content_task
    remove_and_flag_content_task >> audit_log_task
    publish_content_task >> audit_log_task