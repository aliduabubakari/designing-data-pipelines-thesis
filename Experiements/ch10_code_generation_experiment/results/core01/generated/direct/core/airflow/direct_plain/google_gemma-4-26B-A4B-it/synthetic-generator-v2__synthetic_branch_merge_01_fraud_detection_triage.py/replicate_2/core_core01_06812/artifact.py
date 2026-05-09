from datetime import datetime, timedelta
from airflow import DAG
from airflow.operators.python import PythonOperator, BranchPythonOperator
from airflow.operators.empty import EmptyOperator

# Default arguments based on pipeline description
default_args = {
    'owner': 'fraud_detection_team',
    'depends_on_past': False,
    'retries': 2,
    'retry_delay': timedelta(minutes=5),
}

def analyze_transactions_callable(**kwargs):
    """
    Analyzes the transaction batch and calculates a risk score.
    In a real scenario, this would read 'transaction_batch.csv'.
    """
    print("Analyzing transaction_batch.csv...")
    # Simulating a risk score calculation
    # In a real implementation, this would be pulled from XCom or a database
    risk_score = 0.75 
    print(f"Calculated risk_score: {risk_score}")
    return risk_score

def route_transaction_callable(**kwargs):
    """
    Applies routing logic based on the computed risk score.
    Returns the task_id of the next task to execute.
    """
    ti = kwargs['ti']
    risk_score = ti.xcom_pull(task_ids='analyze_transactions')
    
    # Threshold logic: if risk_score > 0.5, manual review, else auto approve
    threshold = 0.5
    if risk_score > threshold:
        print(f"Risk score {risk_score} exceeds threshold {threshold}. Routing to manual review.")
        return 'route_to_manual_review'
    else:
        print(f"Risk score {risk_score} is below threshold {threshold}. Routing to auto approve.")
        return 'route_to_auto_approve'

def route_to_manual_review_callable(**kwargs):
    """Processes high-risk transactions."""
    print("Processing high-risk transactions through manual review path.")
    return "manual_review_status: completed"

def route_to_auto_approve_callable(**kwargs):
    """Processes low-risk transactions."""
    print("Processing low-risk transactions through auto-approval path.")
    return "auto_approval_status: completed"

def send_notification_callable(**kwargs):
    """
    Sends a final processing notification.
    Uses trigger_rule='one_success' (or similar) to ensure it runs after branches converge.
    """
    ti = kwargs['ti']
    # Pulling results from both possible paths
    manual_status = ti.xcom_pull(task_ids='route_to_manual_review')
    auto_status = ti.xcom_pull(task_ids='route_to_auto_approve')
    
    print(f"Finalizing processing. Manual Review Status: {manual_status}, Auto Approval Status: {auto_status}")
    print("Sending processing_complete_notification...")

with DAG(
    dag_id='fraud_detection_triage',
    default_args=default_args,
    description='Process a daily transaction batch, compute risk scores, and route transactions',
    schedule_interval='@daily',
    start_date=datetime(2024, 1, 1),
    catchup=False,
    tags=['fraud_detection', 'batch'],
) as dag:

    analyze_transactions = PythonOperator(
        task_id='analyze_transactions',
        python_callable=analyze_transactions_callable,
    )

    route_transaction = BranchPythonOperator(
        task_id='route_transaction',
        python_callable=route_transaction_callable,
    )

    route_to_manual_review = PythonOperator(
        task_id='route_to_manual_review',
        python_callable=route_to_manual_review_callable,
    )

    route_to_auto_approve = PythonOperator(
        task_id='route_to_auto_approve',
        python_callable=route_to_auto_approve_callable,
    )

    # The notification step must run after the branches converge.
    # Since only one branch will succeed, we use trigger_rule='none_failed_min_one_success' 
    # or 'one_success' to allow the DAG to continue after the branch.
    send_notification = PythonOperator(
        task_id='send_notification',
        python_callable=send_notification_callable,
        trigger_rule='one_success',
    )

    # Define dependencies
    analyze_transactions >> route_transaction
    route_transaction >> [route_to_manual_review, route_to_auto_approve]
    route_to_manual_review >> send_notification
    route_to_auto_approve >> send_notification