from datetime import datetime, timedelta
import os
import csv
from airflow import DAG
from airflow.operators.python import PythonOperator, BranchPythonOperator

default_args = {
    'owner': 'airflow',
    'start_date': datetime(2024, 1, 1),
    'schedule_interval': '@daily',
    'catchup': False,
    'retries': 2,
    'retry_delay': timedelta(minutes=5),
}


def scan_csv_callable(**kwargs):
    file_path = '/data/user_content.csv'
    if not os.path.exists(file_path):
        os.makedirs(os.path.dirname(file_path), exist_ok=True)
        with open(file_path, 'w', newline='') as f:
            writer = csv.writer(f)
            writer.writerow(['id', 'content', 'user_id'])
            writer.writerow(['1', 'Hello world', 'user_1'])
            writer.writerow(['2', 'Toxic content here', 'user_2'])

    scan_results = []
    with open(file_path, 'r') as f:
        reader = csv.DictReader(f)
        for row in reader:
            scan_results.append(row)
    kwargs['ti'].xcom_push(key='scan_results', value=scan_results)
    return scan_results


def toxicity_check_callable(**kwargs):
    ti = kwargs['ti']
    scan_results = ti.xcom_pull(task_ids='scan_csv', key='scan_results')
    if not scan_results:
        return 'publish_content'
    has_toxic = any('toxic' in row.get('content', '').lower() for row in scan_results)
    return 'remove_and_flag_content' if has_toxic else 'publish_content'


def remove_and_flag_content_callable(**kwargs):
    ti = kwargs['ti']
    scan_results = ti.xcom_pull(task_ids='scan_csv', key='scan_results')
    removal_results = []
    for row in scan_results:
        if 'toxic' in row.get('content', '').lower():
            removal_results.append({'id': row['id'], 'action': 'removed', 'flagged': True})
    ti.xcom_push(key='removal_action_results', value=removal_results)
    return removal_results


def publish_content_callable(**kwargs):
    ti = kwargs['ti']
    scan_results = ti.xcom_pull(task_ids='scan_csv', key='scan_results')
    publication_results = []
    for row in scan_results:
        if 'toxic' not in row.get('content', '').lower():
            publication_results.append({'id': row['id'], 'action': 'published'})
    ti.xcom_push(key='publication_results', value=publication_results)
    return publication_results


def audit_log_callable(**kwargs):
    ti = kwargs['ti']
    removal_results = ti.xcom_pull(task_ids='remove_and_flag_content', key='removal_action_results')
    publication_results = ti.xcom_pull(task_ids='publish_content', key='publication_results')

    if removal_results is None:
        removal_results = []
    if publication_results is None:
        publication_results = []

    audit_entry = {
        'removals': removal_results,
        'publications': publication_results,
        'timestamp': datetime.utcnow().isoformat()
    }
    print(f"Audit Log Entry: {audit_entry}")
    return audit_entry


with DAG(
    dag_id='content_moderation_pipeline',
    default_args=default_args,
    description='Scan user-generated content, apply toxicity-based routing, and record audit logs.',
    schedule_interval='@daily',
    catchup=False,
    tags=['content_moderation', 'batch'],
) as dag:

    scan_csv = PythonOperator(
        task_id='scan_csv',
        python_callable=scan_csv_callable,
    )

    toxicity_check = BranchPythonOperator(
        task_id='toxicity_check',
        python_callable=toxicity_check_callable,
    )

    remove_and_flag_content = PythonOperator(
        task_id='remove_and_flag_content',
        python_callable=remove_and_flag_content_callable,
    )

    publish_content = PythonOperator(
        task_id='publish_content',
        python_callable=publish_content_callable,
    )

    audit_log = PythonOperator(
        task_id='audit_log',
        python_callable=audit_log_callable,
        trigger_rule='none_failed_min_one_success',
    )

    scan_csv >> toxicity_check
    toxicity_check >> [remove_and_flag_content, publish_content]
    remove_and_flag_content >> audit_log
    publish_content >> audit_log