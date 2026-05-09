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
    'email_on_failure': False,
    'email_on_retry': False,
    'retries': 2,
    'retry_delay': timedelta(minutes=5),
}

dag = DAG(
    dag_id='content_moderation_pipeline',
    default_args=default_args,
    description='Scan user-generated content, apply toxicity-based routing, remove/flag or publish, and audit.',
    schedule_interval='@daily',
    start_date=days_ago(1),
    catchup=False,
    tags=['content_moderation', 'branch_merge'],
)

def scan_csv_func(**kwargs):
    file_path = '/data/user_content.csv'
    if not os.path.exists(file_path):
        raise FileNotFoundError(f"File {file_path} not found.")
    df = pd.read_csv(file_path)
    scan_results = df.to_dict(orient='records')
    kwargs['ti'].xcom_push(key='scan_results', value=scan_results)
    return scan_results

scan_csv_task = PythonOperator(
    task_id='scan_csv',
    python_callable=scan_csv_func,
    dag=dag,
)

def toxicity_check_func(**kwargs):
    ti = kwargs['ti']
    scan_results = ti.xcom_pull(task_ids='scan_csv', key='scan_results')
    toxicity_threshold = 0.7
    toxic_count = 0
    for record in scan_results:
        if 'toxicity_score' in record:
            if record['toxicity_score'] >= toxicity_threshold:
                toxic_count += 1
    routing_decision = 'remove_and_flag_content' if toxic_count > 0 else 'publish_content'
    ti.xcom_push(key='routing_decision', value=routing_decision)
    return routing_decision

toxicity_check_task = BranchPythonOperator(
    task_id='toxicity_check',
    python_callable=toxicity_check_func,
    dag=dag,
)

def remove_and_flag_content_func(**kwargs):
    ti = kwargs['ti']
    scan_results = ti.xcom_pull(task_ids='scan_csv', key='scan_results')
    removal_action_results = {
        'action': 'removed_and_flagged',
        'count': len(scan_results),
        'details': scan_results
    }
    ti.xcom_push(key='removal_action_results', value=removal_action_results)
    return removal_action_results

remove_and_flag_content_task = PythonOperator(
    task_id='remove_and_flag_content',
    python_callable=remove_and_flag_content_func,
    dag=dag,
)

def publish_content_func(**kwargs):
    ti = kwargs['ti']
    scan_results = ti.xcom_pull(task_ids='scan_csv', key='scan_results')
    publication_results = {
        'action': 'published',
        'count': len(scan_results),
        'details': scan_results
    }
    ti.xcom_push(key='publication_results', value=publication_results)
    return publication_results

publish_content_task = PythonOperator(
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
    ti.xcom_push(key='audit_log_entry', value=audit_log_entry)
    print(f"Audit log entry: {audit_log_entry}")
    return audit_log_entry

audit_log_task = PythonOperator(
    task_id='audit_log',
    python_callable=audit_log_func,
    trigger_rule='none_failed_or_skipped',
    dag=dag,
)

scan_csv_task >> toxicity_check_task
toxicity_check_task >> [remove_and_flag_content_task, publish_content_task]
[remove_and_flag_content_task, publish_content_task] >> audit_log_task