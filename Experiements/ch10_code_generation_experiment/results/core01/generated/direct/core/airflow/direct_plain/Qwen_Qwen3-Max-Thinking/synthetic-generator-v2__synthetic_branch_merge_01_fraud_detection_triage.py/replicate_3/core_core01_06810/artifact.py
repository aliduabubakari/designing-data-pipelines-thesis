from datetime import datetime, timedelta
from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.operators.branch import BranchPythonOperator
from airflow.models import Variable

# Default arguments
default_args = {
    'owner': 'fraud_detection_team',
    'depends_on_past': False,
    'email_on_failure': False,
    'email_on_retry': False,
    'retries': 2,
    'retry_delay': timedelta(minutes=5),
}

def analyze_transactions(**context):
    """
    Analyze transaction_batch.csv and compute a risk_score.
    For simulation, we'll generate a deterministic risk score.
    In real use, this would read the file and compute a model score.
    """
    # Simulate reading transaction_batch.csv and computing risk_score
    risk_score = 0.75  # Example value; in practice, load from file and compute
    context['ti'].xcom_push(key='risk_score', value=risk_score)


def route_transaction(**context):
    """
    Route based on risk_score.
    If risk_score >= 0.5, go to manual review; else auto-approve.
    """
    risk_score = context['ti'].xcom_pull(key='risk_score', task_ids='analyze_transactions')
    if risk_score >= 0.5:
        return 'route_to_manual_review'
    else:
        return 'route_to_auto_approve'


def route_to_manual_review(**context):
    """Simulate manual review process."""
    context['ti'].xcom_push(key='manual_review_status', value='completed')


def route_to_auto_approve(**context):
    """Simulate auto-approval process."""
    context['ti'].xcom_push(key='auto_approval_status', value='approved')


def send_notification(**context):
    """Send final notification after both paths complete."""
    manual_status = context['ti'].xcom_pull(key='manual_review_status', task_ids='route_to_manual_review')
    auto_status = context['ti'].xcom_pull(key='auto_approval_status', task_ids='route_to_auto_approve')
    # In real use, send email or log; here we just simulate
    print(f"Processing complete. Manual: {manual_status}, Auto: {auto_status}")


with DAG(
    dag_id='fraud_detection_triage',
    default_args=default_args,
    description='Fraud Detection Triage Pipeline',
    schedule_interval='@daily',
    start_date=datetime(2024, 1, 1),
    catchup=False,
    tags=['fraud_detection'],
) as dag:

    analyze_transactions_task = PythonOperator(
        task_id='analyze_transactions',
        python_callable=analyze_transactions,
    )

    route_transaction_task = BranchPythonOperator(
        task_id='route_transaction',
        python_callable=route_transaction,
    )

    route_to_manual_review_task = PythonOperator(
        task_id='route_to_manual_review',
        python_callable=route_to_manual_review,
    )

    route_to_auto_approve_task = PythonOperator(
        task_id='route_to_auto_approve',
        python_callable=route_to_auto_approve,
    )

    send_notification_task = PythonOperator(
        task_id='send_notification',
        python_callable=send_notification,
        # This task will wait for both branches to complete
        trigger_rule='none_failed_min_one_success',
    )

    # Set dependencies
    analyze_transactions_task >> route_transaction_task
    route_transaction_task >> [route_to_manual_review_task, route_to_auto_approve_task]
    [route_to_manual_review_task, route_to_auto_approve_task] >> send_notification_task