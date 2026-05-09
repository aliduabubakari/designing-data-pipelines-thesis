from datetime import datetime, timedelta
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

with DAG(
    dag_id='fraud_detection_triage',
    default_args=default_args,
    description='Process daily transaction batch, compute risk scores, route transactions by risk decision, and converge both routes into a final notification step.',
    schedule_interval='@daily',
    catchup=False,
    tags=['fraud_detection', 'batch'],
) as dag:

    def analyze_transactions(**kwargs):
        """Analyze the transaction batch and calculate a risk score."""
        ti = kwargs['ti']
        # In production, read transaction_batch.csv and compute risk score here
        risk_score = 0.75  # Placeholder for computed risk score
        ti.xcom_push(key='risk_score', value=risk_score)
        return risk_score

    def route_transaction(**kwargs):
        """Apply routing logic based on the computed risk score."""
        ti = kwargs['ti']
        risk_score = ti.xcom_pull(task_ids='analyze_transactions', key='risk_score')
        # Routing threshold unknown, defaulting to 0.5
        if risk_score is not None and risk_score > 0.5:
            return 'route_to_manual_review'
        return 'route_to_auto_approve'

    def route_to_manual_review(**kwargs):
        """Send high-risk transactions through the manual-review path."""
        ti = kwargs['ti']
        # routing_decision is implicitly handled by the branch operator
        manual_review_status = 'pending_review'
        ti.xcom_push(key='manual_review_status', value=manual_review_status)
        return manual_review_status

    def route_to_auto_approve(**kwargs):
        """Auto-approve low-risk transactions."""
        ti = kwargs['ti']
        # routing_decision is implicitly handled by the branch operator
        auto_approval_status = 'approved'
        ti.xcom_push(key='auto_approval_status', value=auto_approval_status)
        return auto_approval_status

    def send_notification(**kwargs):
        """Send a final processing notification after branch completion."""
        ti = kwargs['ti']
        manual_status = ti.xcom_pull(task_ids='route_to_manual_review', key='manual_review_status')
        auto_status = ti.xcom_pull(task_ids='route_to_auto_approve', key='auto_approval_status')
        # Send notification logic here
        print(f"Processing complete. Manual: {manual_status}, Auto: {auto_status}")
        return 'processing_complete_notification'

    analyze_task = PythonOperator(
        task_id='analyze_transactions',
        python_callable=analyze_transactions,
    )

    route_task = BranchPythonOperator(
        task_id='route_transaction',
        python_callable=route_transaction,
    )

    manual_task = PythonOperator(
        task_id='route_to_manual_review',
        python_callable=route_to_manual_review,
    )

    auto_task = PythonOperator(
        task_id='route_to_auto_approve',
        python_callable=route_to_auto_approve,
    )

    notify_task = PythonOperator(
        task_id='send_notification',
        python_callable=send_notification,
    )

    # Define explicit dependencies
    analyze_task >> route_task
    route_task >> [manual_task, auto_task]
    manual_task >> notify_task
    auto_task >> notify_task