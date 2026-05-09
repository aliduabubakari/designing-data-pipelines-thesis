from __future__ import annotations

import pendulum
from airflow.models.dag import DAG
from airflow.operators.python import PythonOperator
from airflow.utils.context import Context

default_args = {
    "owner": "airflow",
    "retries": 2,
    "retry_delay": pendulum.duration(minutes=5),
}

def load_customer_segment_csv_callable(context: Context) -> dict:
    """Load customer segment data from CSV file."""
    # Simulate loading customer segment data
    # In real implementation, this would read from filesystem
    customer_segments = {
        "segment_id": "premium_customers",
        "customers": [
            {"id": "cust_001", "email": "user1@example.com", "phone": "+1234567890"},
            {"id": "cust_002", "email": "user2@example.com", "phone": "+1234567891"},
            {"id": "cust_003", "email": "user3@example.com", "phone": "+1234567892"},
        ],
        "total_count": 3
    }
    return customer_segments

def send_email_campaign_callable(context: Context) -> dict:
    """Send email campaign to customer segments."""
    # Pull customer segments from previous task
    ti = context["ti"]
    customer_segments = ti.xcom_pull(task_ids="load_customer_segment_csv")
    
    # Simulate email campaign delivery
    email_results = {
        "campaign_id": "email_campaign_001",
        "segment_id": customer_segments["segment_id"],
        "sent_count": customer_segments["total_count"],
        "delivered_count": customer_segments["total_count"],
        "status": "completed"
    }
    return email_results

def send_sms_campaign_callable(context: Context) -> dict:
    """Send SMS campaign to customer segments."""
    # Pull customer segments from previous task
    ti = context["ti"]
    customer_segments = ti.xcom_pull(task_ids="load_customer_segment_csv")
    
    # Simulate SMS campaign delivery via HTTP API
    sms_results = {
        "campaign_id": "sms_campaign_001",
        "segment_id": customer_segments["segment_id"],
        "sent_count": customer_segments["total_count"],
        "delivered_count": customer_segments["total_count"] - 1,
        "status": "completed"
    }
    return sms_results

def send_push_notification_callable(context: Context) -> dict:
    """Send push notification campaign to customer segments."""
    # Pull customer segments from previous task
    ti = context["ti"]
    customer_segments = ti.xcom_pull(task_ids="load_customer_segment_csv")
    
    # Simulate push notification campaign delivery via HTTP API
    push_results = {
        "campaign_id": "push_campaign_001",
        "segment_id": customer_segments["segment_id"],
        "sent_count": customer_segments["total_count"],
        "delivered_count": customer_segments["total_count"],
        "status": "completed"
    }
    return push_results

with DAG(
    dag_id="multi_channel_marketing_campaign",
    start_date=pendulum.datetime(2024, 1, 1, tz="UTC"),
    schedule_interval="@daily",
    catchup=False,
    default_args=default_args,
    tags=["marketing", "campaign", "fan-out"],
    description="Load customer-segment data and trigger parallel email, SMS, and push-notification campaigns",
) as dag:
    
    load_customer_segment_csv = PythonOperator(
        task_id="load_customer_segment_csv",
        python_callable=load_customer_segment_csv_callable,
    )
    
    send_email_campaign = PythonOperator(
        task_id="send_email_campaign",
        python_callable=send_email_campaign_callable,
    )
    
    send_sms_campaign = PythonOperator(
        task_id="send_sms_campaign",
        python_callable=send_sms_campaign_callable,
    )
    
    send_push_notification = PythonOperator(
        task_id="send_push_notification",
        python_callable=send_push_notification_callable,
    )
    
    # Define fan-out dependencies
    load_customer_segment_csv >> [send_email_campaign, send_sms_campaign, send_push_notification]