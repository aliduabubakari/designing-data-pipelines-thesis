import pendulum
from airflow import DAG
from airflow.operators.python import PythonOperator, BranchPythonOperator
from airflow.sensors.filesystem import FileSensor
from airflow.utils.task_group import TaskGroup

default_args = {
    'owner': 'airflow',
    'depends_on_past': False,
    'start_date': pendulum.datetime(2024, 1, 1, tz="UTC"),
    'retries': 2,
    'retry_delay': pendulum.duration(minutes=5),
    'email_on_failure': False,
    'email_on_retry': False,
}

def analyze_transactions(**kwargs):
    """
    Analyze the transaction batch and calculate a risk score.
    Input: transaction_batch.csv
    Output: risk_score
    """
    import pandas as pd
    import logging
    logging.info("Analyzing transactions...")
    file_path = '/path/to/transaction_batch.csv'
    try:
        df = pd.read_csv(file_path)
        risk_score = df.shape[0] * 0.1
        logging.info(f"Computed risk score: {risk_score}")
        kwargs['ti'].xcom_push(key='risk_score', value=risk_score)
    except Exception as e:
        logging.error(f"Failed to analyze transactions: {e}")
        raise

def route_transaction(**kwargs):
    """
    Apply routing logic based on the computed risk score.
    Input: risk_score
    Output: routing_decision
    """
    import logging
    ti = kwargs['ti']
    risk_score = ti.xcom_pull(task_ids='analyze_transactions', key='risk_score')
    logging.info(f"Routing with risk score: {risk_score}")
    threshold = 5.0
    if risk_score >= threshold:
        decision = 'manual_review'
    else:
        decision = 'auto_approve'
    logging.info(f"Routing decision: {decision}")
    ti.xcom_push(key='routing_decision', value=decision)
    return decision

def route_to_manual_review(**kwargs):
    """
    Send high-risk transactions through the manual-review path.
    Input: routing_decision
    Output: manual_review_status
    """
    import logging
    ti = kwargs['ti']
    decision = ti.xcom_pull(task_ids='route_transaction', key='routing_decision')
    logging.info(f"Manual review path for decision: {decision}")
    if decision == 'manual_review':
        status = 'MANUAL_REVIEW_COMPLETED'
        logging.info(f"Manual review status: {status}")
        ti.xcom_push(key='manual_review_status', value=status)
    else:
        logging.info("Skipping manual review path.")
        ti.xcom_push(key='manual_review_status', value='SKIPPED')

def route_to_auto_approve(**kwargs):
    """
    Auto-approve low-risk transactions.
    Input: routing_decision
    Output: auto_approval_status
    """
    import logging
    ti = kwargs['ti']
    decision = ti.xcom_pull(task_ids='route_transaction', key='routing_decision')
    logging.info(f"Auto-approve path for decision: {decision}")
    if decision == 'auto_approve':
        status = 'AUTO_APPROVAL_COMPLETED'
        logging.info(f"Auto approval status: {status}")
        ti.xcom_push(key='auto_approval_status', value=status)
    else:
        logging.info("Skipping auto-approval path.")
        ti.xcom_push(key='auto_approval_status', value='SKIPPED')

def send_notification(**kwargs):
    """
    Send a final processing notification after branch completion.
    Input: manual_review_status, auto_approval_status
    Output: processing_complete_notification
    """
    import logging
    ti = kwargs['ti']
    manual_status = ti.xcom_pull(task_ids='route_to_manual_review', key='manual_review_status')
    auto_status = ti.xcom_pull(task_ids='route_to_auto_approve', key='auto_approval_status')
    logging.info(f"Manual review status: {manual_status}")
    logging.info(f"Auto approval status: {auto_status}")
    notification = f"Processing complete. Manual: {manual_status}, Auto: {auto_status}"
    logging.info(f"Notification: {notification}")
    ti.xcom_push(key='processing_complete_notification', value=notification)

with DAG(
    dag_id='synthetic-generator-v2__synthetic_branch_merge_01_fraud_detection_triage',
    default_args=default_args,
    description='Fraud Detection Triage Pipeline',
    schedule_interval='@daily',
    catchup=False,
    tags=['fraud_detection', 'branch_merge'],
) as dag:

    wait_for_transaction_file = FileSensor(
        task_id='wait_for_transaction_file',
        filepath='/path/to/transaction_batch.csv',
        poke_interval=30,
        timeout=300,
        mode='poke',
    )

    analyze_transactions_task = PythonOperator(
        task_id='analyze_transactions',
        python_callable=analyze_transactions,
        retries=2,
        retry_delay=pendulum.duration(minutes=5),
    )

    route_transaction_task = BranchPythonOperator(
        task_id='route_transaction',
        python_callable=route_transaction,
        retries=2,
        retry_delay=pendulum.duration(minutes=5),
    )

    route_to_manual_review_task = PythonOperator(
        task_id='route_to_manual_review',
        python_callable=route_to_manual_review,
        retries=2,
        retry_delay=pendulum.duration(minutes=5),
    )

    route_to_auto_approve_task = PythonOperator(
        task_id='route_to_auto_approve',
        python_callable=route_to_auto_approve,
        retries=2,
        retry_delay=pendulum.duration(minutes=5),
    )

    send_notification_task = PythonOperator(
        task_id='send_notification',
        python_callable=send_notification,
        retries=2,
        retry_delay=pendulum.duration(minutes=5),
    )

    wait_for_transaction_file >> analyze_transactions_task >> route_transaction_task
    route_transaction_task >> [route_to_manual_review_task, route_to_auto_approve_task]
    [route_to_manual_review_task, route_to_auto_approve_task] >> send_notification_task