from datetime import datetime, timedelta
from airflow import DAG
from airflow.operators.python import PythonOperator, BranchPythonOperator
from airflow.operators.dummy import DummyOperator

# Default arguments for the DAG
default_args = {
    'owner': 'data_team',
    'retries': 2,
    'retry_delay': timedelta(minutes=5),
    'start_date': datetime(2024, 1, 1),
}

# Define the DAG
with DAG(
    dag_id='content_moderation_pipeline',
    schedule_interval='@daily',
    catchup=False,
    default_args=default_args,
    description='Scan user-generated content, apply toxicity-based routing, and log audit trail.',
    tags=['content_moderation', 'branch_merge'],
) as dag:

    def scan_csv_callable(**context):
        """Simulate scanning a CSV file and returning scan results."""
        # In real implementation, read from /data/user_content.csv
        scan_results = {
            'content_id': '12345',
            'text': 'Sample user content',
            'toxicity_score': 0.85,  # Example score
        }
        context['ti'].xcom_push(key='scan_results', value=scan_results)
        return scan_results

    def toxicity_check_callable(**context):
        """Evaluate toxicity and decide routing path."""
        scan_results = context['ti'].xcom_pull(task_ids='scan_csv', key='scan_results')
        toxicity_score = scan_results.get('toxicity_score', 0.0)
        threshold = 0.7

        if toxicity_score >= threshold:
            return 'remove_and_flag_content'
        else:
            return 'publish_content'

    def remove_and_flag_content_callable(**context):
        """Remove toxic content and flag account."""
        scan_results = context['ti'].xcom_pull(task_ids='scan_csv', key='scan_results')
        removal_action_results = {
            'action': 'removed',
            'content_id': scan_results['content_id'],
            'reason': 'toxicity_score_above_threshold',
        }
        context['ti'].xcom_push(key='removal_action_results', value=removal_action_results)

    def publish_content_callable(**context):
        """Publish safe content."""
        scan_results = context['ti'].xcom_pull(task_ids='scan_csv', key='scan_results')
        publication_results = {
            'action': 'published',
            'content_id': scan_results['content_id'],
        }
        context['ti'].xcom_push(key='publication_results', value=publication_results)

    def audit_log_callable(**context):
        """Write audit log entry."""
        # Pull from both possible upstream paths
        removal_results = context['ti'].xcom_pull(task_ids='remove_and_flag_content', key='removal_action_results')
        publication_results = context['ti'].xcom_pull(task_ids='publish_content', key='publication_results')
        
        audit_log_entry = removal_results or publication_results or {}
        audit_log_entry['audit_timestamp'] = context['ts']
        # In real implementation, write to audit log system
        print(f"Audit log entry: {audit_log_entry}")

    # Task definitions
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
        trigger_rule='none_failed_or_skipped',  # Ensure it runs after either branch
    )

    # Dummy join task to handle merge (optional but clarifies structure)
    join = DummyOperator(
        task_id='join',
        trigger_rule='none_failed_or_skipped',
    )

    # Set dependencies
    scan_csv >> toxicity_check
    toxicity_check >> [remove_and_flag_content, publish_content]
    remove_and_flag_content >> join
    publish_content >> join
    join >> audit_log