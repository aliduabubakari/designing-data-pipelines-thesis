import pandas as pd
from datetime import datetime, timedelta
from airflow import DAG
from airflow.operators.python import PythonOperator, BranchPythonOperator
from airflow.utils.trigger_rule import TriggerRule

# Default arguments as per pipeline description
default_args = {
    'owner': 'airflow',
    'depends_on_past': False,
    'start_date': datetime(2024, 1, 1),
    'email_on_failure': False,
    'email_on_retry': False,
    'retries': 2,
    'retry_delay': timedelta(minutes=5),
}

def scan_csv_func(**context):
    """Scan the CSV file of user-generated content."""
    file_path = '/data/user_content.csv'
    # Simulating reading the CSV
    # df = pd.read_csv(file_path)
    # For demonstration, we create a mock result
    scan_results = [
        {'id': 1, 'content': 'I love this!', 'user': 'user_a'},
        {'id': 2, 'content': 'I hate everything!', 'user': 'user_b'},
    ]
    context['ti'].xcom_push(key='scan_results', value=scan_results)
    print(f"Successfully scanned {file_path}")

def toxicity_check_func(**context):
    """Evaluate toxicity and choose the downstream moderation path."""
    ti = context['ti']
    scan_results = ti.xcom_pull(key='scan_results', task_ids='scan_csv')
    
    # Conceptual toxicity threshold
    THRESHOLD = 0.7
    
    # Simulating a toxicity check logic
    # In a real scenario, this would call an ML model
    is_toxic = any(len(item['content']) > 10 and 'hate' in item['content'].lower() for item in scan_results)
    
    if is_toxic:
        print(f"Toxicity detected above {THRESHOLD}. Routing to removal.")
        return 'remove_and_flag_content'
    else:
        print(f"Toxicity below {THRESHOLD}. Routing to publication.")
        return 'publish_content'

def remove_and_flag_content_func(**context):
    """Remove toxic content and flag the associated account for review."""
    ti = context['ti']
    scan_results = ti.xcom_pull(key='scan_results', task_ids='scan_csv')
    
    # Logic to remove and flag
    removal_results = {"action": "removed", "count": len(scan_results), "status": "flagged"}
    ti.xcom_push(key='removal_action_results', value=removal_results)
    print("Toxic content removed and accounts flagged.")

def publish_content_func(**context):
    """Publish safe content to the platform."""
    ti = context['ti']
    scan_results = ti.xcom_pull(key='scan_results', task_ids='scan_csv')
    
    # Logic to publish
    publication_results = {"action": "published", "count": len(scan_results), "status": "success"}
    ti.xcom_push(key='publication_results', value=publication_results)
    print("Safe content published to platform.")

def audit_log_func(**context):
    """Write an audit-log entry for the moderation action."""
    ti = context['ti']
    removal_res = ti.xcom_pull(key='removal_action_results', task_ids='remove_and_flag_content')
    publish_res = ti.xcom_pull(key='publication_results', task_ids='publish_content')
    
    log_entry = {
        "timestamp": datetime.now().isoformat(),
        "removal_details": removal_res,
        "publication_details": publish_res
    }
    print(f"Audit Log Entry Created: {log_entry}")
    return log_entry

with DAG(
    dag_id='synthetic-generator-v2__synthetic_branch_merge_05_content_moderation_pipeline',
    default_args=default_args,
    description='Scan user-generated content, apply toxicity routing, and audit results',
    schedule_interval='@daily',
    catchup=False,
    tags=['content_moderation', 'batch'],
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

    audit_log = PythonOperator(
        task_id='audit_log',
        python_callable=audit_log_func,
        trigger_rule=TriggerRule.NONE_FAILED_MIN_ONE_SUCCESS,
    )

    # Topology: scan_csv -> toxicity_check -> (remove_and_flag_content OR publish_content) -> audit_log
    scan_csv >> toxicity_check
    toxicity_check >> [remove_and_flag_content, publish_content]
    [remove_and_flag_content, publish_content] >> audit_log