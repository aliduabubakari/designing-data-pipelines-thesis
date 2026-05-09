import pendulum
from airflow import DAG
from airflow.operators.python import PythonOperator, BranchPythonOperator
from airflow.sensors.filesystem import FileSensor
from airflow.utils.task_group import TaskGroup

default_args = {
    "owner": "airflow",
    "depends_on_past": False,
    "start_date": pendulum.datetime(2024, 1, 1, tz="UTC"),
    "retries": 2,
    "retry_delay": pendulum.duration(minutes=5),
    "email_on_failure": False,
    "email_on_retry": False,
}

def analyze_transactions(**kwargs):
    # Simulate reading transaction_batch.csv and computing risk score
    # In a real scenario, you would read the file and compute the score
    print("Analyzing transactions from transaction_batch.csv")
    risk_score = 0.75  # Example computed risk score
    kwargs["ti"].xcom_push(key="risk_score", value=risk_score)
    return risk_score

def route_transaction(**kwargs):
    ti = kwargs["ti"]
    risk_score = ti.xcom_pull(task_ids="analyze_transactions", key="risk_score")
    # Example routing logic: if risk_score > 0.5, route to manual review
    if risk_score > 0.5:
        routing_decision = "manual_review"
    else:
        routing_decision = "auto_approve"
    ti.xcom_push(key="routing_decision", value=routing_decision)
    return routing_decision

def route_to_manual_review(**kwargs):
    ti = kwargs["ti"]
    routing_decision = ti.xcom_pull(task_ids="route_transaction", key="routing_decision")
    if routing_decision == "manual_review":
        print("Routing to manual review")
        manual_review_status = "MANUAL_REVIEW_COMPLETED"
        ti.xcom_push(key="manual_review_status", value=manual_review_status)
        return manual_review_status
    else:
        print("Skipping manual review")
        return None

def route_to_auto_approve(**kwargs):
    ti = kwargs["ti"]
    routing_decision = ti.xcom_pull(task_ids="route_transaction", key="routing_decision")
    if routing_decision == "auto_approve":
        print("Routing to auto approve")
        auto_approval_status = "AUTO_APPROVAL_COMPLETED"
        ti.xcom_push(key="auto_approval_status", value=auto_approval_status)
        return auto_approval_status
    else:
        print("Skipping auto approval")
        return None

def send_notification(**kwargs):
    ti = kwargs["ti"]
    manual_review_status = ti.xcom_pull(task_ids="route_to_manual_review", key="manual_review_status")
    auto_approval_status = ti.xcom_pull(task_ids="route_to_auto_approve", key="auto_approval_status")
    # In a real scenario, you would send an email or log a notification
    print(f"Notification sent. Manual review status: {manual_review_status}, Auto approval status: {auto_approval_status}")
    processing_complete_notification = "PROCESSING_COMPLETE"
    ti.xcom_push(key="processing_complete_notification", value=processing_complete_notification)
    return processing_complete_notification

with DAG(
    dag_id="synthetic-generator-v2__synthetic_branch_merge_01_fraud_detection_triage",
    default_args=default_args,
    description="Fraud Detection Triage Pipeline",
    schedule_interval="@daily",
    catchup=False,
    tags=["fraud_detection", "branch_merge"],
) as dag:

    # Sensor to wait for the transaction batch file
    wait_for_transaction_file = FileSensor(
        task_id="wait_for_transaction_file",
        filepath="transaction_batch.csv",
        mode="poke",
        poke_interval=30,
        timeout=300,
    )

    analyze_transactions_task = PythonOperator(
        task_id="analyze_transactions",
        python_callable=analyze_transactions,
        retries=2,
        retry_delay=pendulum.duration(minutes=5),
    )

    route_transaction_task = BranchPythonOperator(
        task_id="route_transaction",
        python_callable=route_transaction,
        retries=2,
        retry_delay=pendulum.duration(minutes=5),
    )

    route_to_manual_review_task = PythonOperator(
        task_id="route_to_manual_review",
        python_callable=route_to_manual_review,
        retries=2,
        retry_delay=pendulum.duration(minutes=5),
    )

    route_to_auto_approve_task = PythonOperator(
        task_id="route_to_auto_approve",
        python_callable=route_to_auto_approve,
        retries=2,
        retry_delay=pendulum.duration(minutes=5),
    )

    send_notification_task = PythonOperator(
        task_id="send_notification",
        python_callable=send_notification,
        retries=2,
        retry_delay=pendulum.duration(minutes=5),
        trigger_rule="none_failed",
    )

    # Define task dependencies
    wait_for_transaction_file >> analyze_transactions_task
    analyze_transactions_task >> route_transaction_task
    route_transaction_task >> [route_to_manual_review_task, route_to_auto_approve_task]
    [route_to_manual_review_task, route_to_auto_approve_task] >> send_notification_task