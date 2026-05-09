from datetime import datetime, timedelta
from airflow import DAG
from airflow.operators.python import PythonOperator, BranchPythonOperator
from airflow.utils.trigger_rule import TriggerRule

# Default arguments based on pipeline description
default_args = {
    'owner': 'fraud_detection_team',
    'depends_on_past': False,
    'start_date': datetime(2024, 1, 1),
    'email_on_failure': False,
    'email_on_retry': False,
    'retries': 2,
    'retry_delay': timedelta(minutes=5),
}

def analyze_transactions_callable(**kwargs):
    """
    Analyzes the transaction batch (transaction_batch.csv) and calculates a risk score.
    """
    print("Reading transaction_batch.csv...")
    # Simulating risk score calculation
    risk_score = 0.75  # Example score
    print(f"Calculated risk_score: {risk_score}")
    return risk_score

def route_transaction_callable(**kwargs):
    """
    Applies routing logic based on the computed risk score.
    Returns the task_id of the next branch to follow.
    """
    ti = kwargs['ti']
    risk_score = ti.xcom_pull(task_ids='analyze_transactions')
    
    # Threshold logic: if score > 0.5, manual review, else auto approve
    threshold = 0.5
    if risk_score > threshold:
        print(f"Risk score {risk_score} exceeds threshold {threshold}. Routing to manual review.")
        return 'route_to_manual_review'
    else:
        print(f"Risk score {risk_score} is below threshold {threshold}. Routing to auto-approve.")
        return 'route_to_auto_approve'

def route_to_manual_review_callable(**kwargs):
    """
    Processes high-risk transactions through the manual-review path.
    """
    print("Processing high-risk transactions via manual review path...")
    return "manual_review_status: COMPLETED"

def route_to_auto_approve_callable(**kwargs):
    """
    Processes low-risk transactions through the auto-approval path.
    """
    print("Processing low-risk transactions via auto-approval path...")
    return "auto_approval_status: COMPLETED"

def send_notification_callable(**kwargs):
    """
    Sends a final processing notification after both branches converge.
    Uses TriggerRule.NONE_FAILED_MIN_ONE_SUCCESS to handle the branch merge.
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

    send_notification = PythonOperator(
        task_id='send_notification',
        python_callable=send_notification_callable,
        # TriggerRule.NONE_FAILED_MIN_ONE_SUCCESS is used because in a branch, 
        # one of the paths will be skipped. This ensures the notification 
        # runs as long as the chosen path succeeds.
        trigger_rule=TriggerRule.NONE_FAILED_MIN_ONE_SUCCESS,
    )

    # Define dependencies
    analyze_transactions >> route_transaction
    route_transaction >> [route_to_manual_review, route_to_auto_approve]
    route_to_manual_review >> send_notification
    route_to_auto_approve >> send_notification