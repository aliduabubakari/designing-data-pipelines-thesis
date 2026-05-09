from datetime import datetime, timedelta
from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.utils.task_group import TaskGroup

default_args = {
    'retries': 2,
    'retry_delay': timedelta(minutes=5),
}

def analyze_transactions():
    """
    Analyze the transaction batch and calculate a risk score.
    Reads transaction_batch.csv and returns risk_score per transaction.
    """
    # In production: read /opt/airflow/data/transaction_batch.csv
    # For demo: return dummy risk scores
    risk_score = {
        'txn_001': 0.15,
        'txn_002': 0.72,
        'txn_003': 0.45,
        'txn_004': 0.88,
        'txn_005': 0.33,
    }
    return risk_score

def route_transaction(risk_score):
    """
    Apply routing logic based on the computed risk score.
    Returns routing_decision with two lists: manual and auto.
    """
    manual = []
    auto = []
    for txn_id, score in risk_score.items():
        if score > 0.7:
            manual.append(txn_id)
        else:
            auto.append(txn_id)
    return {'manual': manual, 'auto': auto}

def route_to_manual_review(routing_decision):
    """
    Send high-risk transactions through the manual-review path.
    Processes transactions in routing_decision['manual'].
    """
    manual_list = routing_decision.get('manual', [])
    # In production: process each transaction for manual review
    return {
        'status': 'manual_review_complete',
        'processed_count': len(manual_list),
        'transactions': manual_list
    }

def route_to_auto_approve(routing_decision):
    """
    Auto-approve low-risk transactions.
    Processes transactions in routing_decision['auto'].
    """
    auto_list = routing_decision.get('auto', [])
    # In production: auto-approve each transaction
    return {
        'status': 'auto_approval_complete',
        'processed_count': len(auto_list),
        'transactions': auto_list
    }

def send_notification(manual_review_status, auto_approval_status):
    """
    Send a final processing notification after branch completion.
    """
    # In production: send email/Slack notification with both statuses
    print(f"Manual review: {manual_review_status}")
    print(f"Auto approval: {auto_approval_status}")
    return {
        'status': 'notification_sent',
        'manual_review': manual_review_status,
        'auto_approval': auto_approval_status
    }

with DAG(
    dag_id='fraud_detection_triage',
    schedule_interval='@daily',
    start_date=datetime(2024, 1, 1),
    catchup=False,
    default_args=default_args,
    tags=['fraud_detection', 'branch_merge'],
    doc_md="""
    Fraud Detection Triage Pipeline
    Processes daily transaction batch, computes risk scores, routes by risk decision,
    and converges both routes into a final notification.
    """
) as dag:

    analyze_transactions = PythonOperator(
        task_id='analyze_transactions',
        python_callable=analyze_transactions,
    )

    route_transaction = PythonOperator(
        task_id='route_transaction',
        python_callable=route_transaction,
        op_kwargs={'risk_score': "{{ ti.xcom_pull(task_ids='analyze_transactions') }}"},
    )

    with TaskGroup(group_id='processing_routes') as processing_routes:
        route_to_manual_review = PythonOperator(
            task_id='route_to_manual_review',
            python_callable=route_to_manual_review,
            op_kwargs={'routing_decision': "{{ ti.xcom_pull(task_ids='route_transaction') }}"},
        )

        route_to_auto_approve = PythonOperator(
            task_id='route_to_auto_approve',
            python_callable=route_to_auto_approve,
            op_kwargs={'routing_decision': "{{ ti.xcom_pull(task_ids='route_transaction') }}"},
        )

    send_notification = PythonOperator(
        task_id='send_notification',
        python_callable=send_notification,
        op_kwargs={
            'manual_review_status': "{{ ti.xcom_pull(task_ids='processing_routes.route_to_manual_review') }}",
            'auto_approval_status': "{{ ti.xcom_pull(task_ids='processing_routes.route_to_auto_approve') }}",
        },
    )

    analyze_transactions >> route_transaction >> processing_routes >> send_notification