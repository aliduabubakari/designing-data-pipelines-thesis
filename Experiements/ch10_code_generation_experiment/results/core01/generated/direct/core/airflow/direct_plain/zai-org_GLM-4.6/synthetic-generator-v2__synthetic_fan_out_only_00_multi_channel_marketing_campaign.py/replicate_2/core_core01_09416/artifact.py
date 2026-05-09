from __future__ import annotations

import pendulum
from datetime import timedelta
from typing import Any, Dict

import pandas as pd
import requests

from airflow.models.dag import DAG
from airflow.operators.python import PythonOperator
from airflow.exceptions import AirflowException


default_args = {
    "owner": "marketing",
    "depends_on_past": False,
    "start_date": pendulum.datetime(2024, 1, 1, tz="UTC"),
    "retries": 2,
    "retry_delay": timedelta(minutes=5),
    "email_on_failure": False,
    "email_on_retry": False,
}


def load_customer_segment_csv(**context: Any) -> Dict[str, Any]:
    """
    Load customer segment data from CSV file.
    
    Returns:
        Dict containing customer segments data
    """
    try:
        # In a real implementation, this would read from an actual file
        # For demonstration, we'll create sample data
        customer_segments = {
            "segments": [
                {
                    "segment_id": "seg_001",
                    "customers": [
                        {"customer_id": "cust_001", "email": "user1@example.com", "phone": "+1234567890"},
                        {"customer_id": "cust_002", "email": "user2@example.com", "phone": "+1234567891"},
                    ]
                },
                {
                    "segment_id": "seg_002",
                    "customers": [
                        {"customer_id": "cust_003", "email": "user3@example.com", "phone": "+1234567892"},
                    ]
                }
            ],
            "total_customers": 3,
            "campaign_id": f"campaign_{context['ds_nodash']}"
        }
        
        print(f"Loaded {customer_segments['total_customers']} customers across {len(customer_segments['segments'])} segments")
        return customer_segments
        
    except Exception as e:
        raise AirflowException(f"Failed to load customer segment CSV: {str(e)}")


def send_email_campaign(**context: Any) -> Dict[str, Any]:
    """
    Send email campaign to customer segments.
    
    Returns:
        Dict containing email campaign results
    """
    try:
        # Get customer segments from previous task
        customer_segments = context["task_instance"].xcom_pull(
            task_ids="load_customer_segment_csv"
        )
        
        if not customer_segments:
            raise AirflowException("No customer segments data available")
        
        # Simulate email campaign sending
        email_results = {
            "campaign_id": customer_segments["campaign_id"],
            "channel": "email",
            "sent_count": 0,
            "failed_count": 0,
            "details": []
        }
        
        for segment in customer_segments["segments"]:
            for customer in segment["customers"]:
                # Simulate API call to email service
                try:
                    # In real implementation: requests.post(email_service_url, json={...})
                    email_response = {"status": "sent", "message_id": f"email_{customer['customer_id']}"}
                    email_results["sent_count"] += 1
                    email_results["details"].append({
                        "customer_id": customer["customer_id"],
                        "email": customer["email"],
                        "status": email_response["status"],
                        "message_id": email_response["message_id"]
                    })
                except Exception as e:
                    email_results["failed_count"] += 1
                    email_results["details"].append({
                        "customer_id": customer["customer_id"],
                        "email": customer["email"],
                        "status": "failed",
                        "error": str(e)
                    })
        
        print(f"Email campaign completed: {email_results['sent_count']} sent, {email_results['failed_count']} failed")
        return email_results
        
    except Exception as e:
        raise AirflowException(f"Failed to send email campaign: {str(e)}")


def send_sms_campaign(**context: Any) -> Dict[str, Any]:
    """
    Send SMS campaign to customer segments.
    
    Returns:
        Dict containing SMS campaign results
    """
    try:
        # Get customer segments from previous task
        customer_segments = context["task_instance"].xcom_pull(
            task_ids="load_customer_segment_csv"
        )
        
        if not customer_segments:
            raise AirflowException("No customer segments data available")
        
        # Simulate SMS campaign sending
        sms_results = {
            "campaign_id": customer_segments["campaign_id"],
            "channel": "sms",
            "sent_count": 0,
            "failed_count": 0,
            "details": []
        }
        
        for segment in customer_segments["segments"]:
            for customer in segment["customers"]:
                # Simulate API call to SMS service
                try:
                    # In real implementation: requests.post(sms_service_url, json={...})
                    sms_response = {"status": "delivered", "sms_id": f"sms_{customer['customer_id']}"}
                    sms_results["sent_count"] += 1
                    sms_results["details"].append({
                        "customer_id": customer["customer_id"],
                        "phone": customer["phone"],
                        "status": sms_response["status"],
                        "sms_id": sms_response["sms_id"]
                    })
                except Exception as e:
                    sms_results["failed_count"] += 1
                    sms_results["details"].append({
                        "customer_id": customer["customer_id"],
                        "phone": customer["phone"],
                        "status": "failed",
                        "error": str(e)
                    })
        
        print(f"SMS campaign completed: {sms_results['sent_count']} sent, {sms_results['failed_count']} failed")
        return sms_results
        
    except Exception as e:
        raise AirflowException(f"Failed to send SMS campaign: {str(e)}")


def send_push_notification(**context: Any) -> Dict[str, Any]:
    """
    Send push notification campaign to customer segments.
    
    Returns:
        Dict containing push notification campaign results
    """
    try:
        # Get customer segments from previous task
        customer_segments = context["task_instance"].xcom_pull(
            task_ids="load_customer_segment_csv"
        )
        
        if not customer_segments:
            raise AirflowException("No customer segments data available")
        
        # Simulate push notification campaign sending
        push_results = {
            "campaign_id": customer_segments["campaign_id"],
            "channel": "push_notification",
            "sent_count": 0,
            "failed_count": 0,
            "details": []
        }
        
        for segment in customer_segments["segments"]:
            for customer in segment["customers"]:
                # Simulate API call to push notification service
                try:
                    # In real implementation: requests.post(push_service_url, json={...})
                    push_response = {"status": "delivered", "push_id": f"push_{customer['customer_id']}"}
                    push_results["sent_count"] += 1
                    push_results["details"].append({
                        "customer_id": customer["customer_id"],
                        "status": push_response["status"],
                        "push_id": push_response["push_id"]
                    })
                except Exception as e:
                    push_results["failed_count"] += 1
                    push_results["details"].append({
                        "customer_id": customer["customer_id"],
                        "status": "failed",
                        "error": str(e)
                    })
        
        print(f"Push notification campaign completed: {push_results['sent_count']} sent, {push_results['failed_count']} failed")
        return push_results
        
    except Exception as e:
        raise AirflowException(f"Failed to send push notification campaign: {str(e)}")


with DAG(
    dag_id="multi_channel_marketing_campaign",
    doc_md="""
    ### Multi-Channel Marketing Campaign
    
    This pipeline loads customer segment data and triggers parallel email, SMS, and push-notification campaigns.
    
    **Topology Pattern:** Fan-out only
    **Execution Model:** Batch
    **Business Domain:** Marketing
    """,
    schedule_interval="@daily",
    catchup=False,
    tags=["marketing", "campaign", "fan-out"],
    default_args=default_args,
) as dag:
    
    load_customer_segment_csv_task = PythonOperator(
        task_id="load_customer_segment_csv",
        python_callable=load_customer_segment_csv,
    )
    
    send_email_campaign_task = PythonOperator(
        task_id="send_email_campaign",
        python_callable=send_email_campaign,
    )
    
    send_sms_campaign_task = PythonOperator(
        task_id="send_sms_campaign",
        python_callable=send_sms_campaign,
    )
    
    send_push_notification_task = PythonOperator(
        task_id="send_push_notification",
        python_callable=send_push_notification,
    )
    
    # Define fan-out dependencies
    load_customer_segment_csv_task >> [
        send_email_campaign_task,
        send_sms_campaign_task,
        send_push_notification_task,
    ]