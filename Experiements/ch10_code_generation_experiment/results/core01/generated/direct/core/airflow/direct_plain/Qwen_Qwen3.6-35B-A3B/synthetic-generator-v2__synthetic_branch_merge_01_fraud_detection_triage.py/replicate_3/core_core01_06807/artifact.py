from datetime import datetime, timedelta
from airflow import DAG
from airflow.operators.python import PythonOperator

default_args = {
    "owner": "airflow",
    "retries": 2,
    "retry_delay": timedelta(minutes=5),
}

with DAG(
    dag_id="fraud_detection_triage",
    schedule_interval="@daily",
    catchup=False,
    start_date=datetime(2024, 1, 1),
    default_args=default_args,
    tags=["fraud_detection", "batch"],
) as dag:

    def analyze_transactions_callable(**kwargs):
        """Analyze the transaction batch and calculate a risk score."""
        # In production, read transaction_batch.csv and compute risk_score
        risk_score = 0.75  # Placeholder for actual file processing logic
        return {"risk_score": risk_score}

    def route_transaction_callable(**kwargs):
        """Apply routing logic based on the computed risk score."""
        ti = kwargs["ti"]
        risk_data = ti.xcom_pull(task_ids="analyze_transactions", key="return_value")
        risk_score = risk_data.get("risk_score", 0) if risk_data else 0

        # Unknown threshold: defaulting to 0.5 for demonstration
        if risk_score > 0.5:
            return {"routing_decision": "high_risk"}
        return {"routing_decision": "low_risk"}

    def route_to_manual_review_callable(**kwargs):
        """Send high-risk transactions through the manual-review path."""
        ti = kwargs["ti"]
        decision = ti.xcom_pull(task_ids="route_transaction", key="return_value")
        # Process high-risk transactions
        return {"manual_review_status": "queued_for_manual_review"}

    def route_to_auto_approve_callable(**kwargs):
        """Auto-approve low-risk transactions."""
        ti = kwargs["ti"]
        decision = ti.xcom_pull(task_ids="route_transaction", key="return_value")
        # Process low-risk transactions
        return {"auto_approval_status": "auto_approved"}

    def send_notification_callable(**kwargs):
        """Send a final processing notification after branch completion."""
        ti = kwargs["ti"]
        manual_status = ti.xcom_pull(task_ids="route_to_manual_review", key="return_value")
        auto_status = ti.xcom_pull(task_ids="route_to_auto_approve", key="return_value")
        # Send notification via email/log (channel unknown)
        return {"processing_complete_notification": "sent"}

    t_analyze = PythonOperator(
        task_id="analyze_transactions",
        python_callable=analyze_transactions_callable,
    )

    t_route = PythonOperator(
        task_id="route_transaction",
        python_callable=route_transaction_callable,
    )

    t_manual = PythonOperator(
        task_id="route_to_manual_review",
        python_callable=route_to_manual_review_callable,
    )

    t_auto = PythonOperator(
        task_id="route_to_auto_approve",
        python_callable=route_to_auto_approve_callable,
    )

    t_notify = PythonOperator(
        task_id="send_notification",
        python_callable=send_notification_callable,
    )

    t_analyze >> t_route >> [t_manual, t_auto] >> t_notify