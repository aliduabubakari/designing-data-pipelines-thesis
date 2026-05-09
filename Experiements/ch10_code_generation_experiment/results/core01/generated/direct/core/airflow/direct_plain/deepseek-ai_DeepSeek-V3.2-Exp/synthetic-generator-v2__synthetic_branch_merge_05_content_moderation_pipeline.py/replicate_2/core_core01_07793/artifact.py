from airflow import DAG
from airflow.operators.python import PythonOperator, BranchPythonOperator
from airflow.utils.dates import days_ago
from datetime import timedelta
import pandas as pd
import json
import os

default_args = {
    'owner': 'airflow',
    'depends_on_past': False,
    'start_date': days_ago(1),
    'retries': 2,
    'retry_delay': timedelta(minutes=5),
    'email_on_failure': False,
    'email_on_retry': False,
}

dag = DAG(
    'content_moderation_pipeline',
    default_args=default_args,
    description='Scan user-generated content, apply toxicity-based routing, and log audit.',
    schedule_interval='@daily',
    catchup=False,
    start_date=days_ago(1),
)

def scan_csv_func(**kwargs):
    file_path = '/data/user_content.csv'
    if not os.path.exists(file_path):
        raise FileNotFoundError(f"File {file_path} not found.")
    df = pd.read_csv(file_path)
    scan_results = df.to_dict(orient='records')
    kwargs['ti'].xcom_push(key='scan_results', value=scan_results)
    return scan_results

scan_csv = PythonOperator(
    task_id='scan_csv',
    python_callable=scan_csv_func,
    dag=dag,
)

def toxicity_check_func(**kwargs):
    ti = kwargs['ti']
    scan_results = ti.xcom_pull(task_ids='scan_csv', key='scan_results')
    toxicity_threshold = 0.7
    total_toxicity_score = 0.0
    for record in scan_results:
        if 'toxicity_score' in record:
            total_toxicity_score += record.get('toxicity_score', 0.0)
        else:
            total_toxicity_score += 0.0
    avg_toxicity = total_toxicity_score / len(scan_results) if scan_results else 0.0
    routing_decision = 'remove_and_flag_content' if avg_toxicity >= toxicity_threshold else 'publish_content'
    ti.xcom_push(key='routing_decision', value=routing_decision)
    return routing_decision

toxicity_check = BranchPythonOperator(
    task_id='toxicity_check',
    python_callable=toxicity_check_func,
    dag=dag,
)

def remove_and_flag_content_func(**kwargs):
    ti = kwargs['ti']
    scan_results = ti.xcom_pull(task_ids='scan_csv', key='scan_results')
    removal_action_results = {
        'action': 'removed_and_flagged',
        'content_count': len(scan_results),
        'details': 'Content removed and account flagged for review.'
    }
    ti.xcom_push(key='removal_action_results', value=removal_action_results)
    return removal_action_results

remove_and_flag_content = PythonOperator(
    task_id='remove_and_flag_content',
    python_callable=remove_and_flag_content_func,
    dag=dag,
)

def publish_content_func(**kwargs):
    ti = kwargs['ti']
    scan_results = ti.xcom_pull(task_ids='scan_csv', key='scan_results')
    publication_results = {
        'action': 'published',
        'content_count': len(scan_results),
        'details': 'Content published to platform.'
    }
    ti.xcom_push(key='publication_results', value=publication_results)
    return publication_results

publish_content = PythonOperator(
    task_id='publish_content',
    python_callable=publish_content_func,
    dag=dag,
)

def audit_log_func(**kwargs):
    ti = kwargs['ti']
    removal_action_results = ti.xcom_pull(task_ids='remove_and_flag_content', key='removal_action_results')
    publication_results = ti.xcom_pull(task_ids='publish_content', key='publication_results')
    audit_log_entry = {
        'removal_action': removal_action_results,
        'publication_action': publication_results,
        'timestamp': pd.Timestamp.now().isoformat()
    }
    log_file_path = '/data/audit_log.json'
    if os.path.exists(log_file_path):
        with open(log_file_path, 'r') as f:
            logs = json.load(f)
    else:
        logs = []
    logs.append(audit_log_entry)
    with open(log_file_path, 'w') as f:
        json.dump(logs, f, indent=2)
    ti.xcom_push(key='audit_log_entry', value=audit_log_entry)
    return audit_log_entry

audit_log = PythonOperator(
    task_id='audit_log',
    python_callable=audit_log_func,
    trigger_rule='none_failed',
    dag=dag,
)

scan_csv >> toxicity_check
toxicity_check >> remove_and_flag_content
toxicity_check >> publish_content
remove_and_flag_content >> audit_log
publish_content >> audit_log