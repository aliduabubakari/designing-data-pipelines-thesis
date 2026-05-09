from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.models import Variable
from datetime import datetime, timedelta
import logging
import csv
import os
import requests

default_args = {
    'owner': 'airflow',
    'depends_on_past': False,
    'retries': 2,
    'retry_delay': timedelta(minutes=5),
    'email_on_failure': False,
    'email_on_retry': False,
}

def load_customer_segment_csv(**context):
    """
    Load customer segment data from CSV file.
    Uses Airflow Variable 'customer_segment_csv_path' for file location.
    Pushes loaded data to XCom key 'customer_segments'.
    """
    ti = context['ti']
    csv_path = Variable.get("customer_segment_csv_path", default_var="/opt/airflow/data/customer_segment.csv")
    
    if not os.path.exists(csv_path):
        raise FileNotFoundError(f"Customer segment CSV not found at: {csv_path}")
    
    customer_segments = []
    try:
        with open(csv_path, 'r', newline='', encoding='utf-8') as csvfile:
            reader = csv.DictReader(csvfile)
            for row in reader:
                customer_segments.append(row)
        
        logging.info(f"Successfully loaded {len(customer_segments)} customer segments from {csv_path}")
        ti.xcom_push(key='customer_segments', value=customer_segments)
        
    except Exception as e:
        logging.error(f"Failed to load customer segment CSV: {str(e)}")
        raise

def send_email_campaign(**context):
    """
    Send email campaign to customer segments.
    Pulls 'customer_segments' from XCom.
    Pushes results to XCom key 'email_campaign_results'.
    """
    ti = context['ti']
    customer_segments = ti.xcom_pull(task_ids='load_customer_segment_csv', key='customer_segments')
    
    if not customer_segments:
        raise ValueError("No customer segments found for email campaign")
    
    try:
        # In production, integrate with email service API (e.g., SendGrid, AWS SES)
        # For now, simulate campaign dispatch
        email_service_url = Variable.get("email_service_url", default_var="http://localhost:8000/email")
        payload = {
            "campaign_id": "multi_channel_2024",
            "recipients": customer_segments,
            "template": "marketing_campaign_v2"
        }
        
        # Simulate API call (commented for safety)
        # response = requests.post(email_service_url, json=payload, timeout=30)
        # response.raise_for_status()
        
        logging.info(f"Email campaign dispatched to {len(customer_segments)} recipients")
        results = {
            "status": "success",
            "recipients_count": len(customer_segments),
            "campaign_type": "email"
        }
        ti.xcom_push(key='email_campaign_results', value=results)
        
    except Exception as e:
        logging.error(f"Email campaign failed: {str(e)}")
        raise

def send_sms_campaign(**context):
    """
    Send SMS campaign via HTTP API.
    Pulls 'customer_segments' from XCom.
    Pushes results to XCom key 'sms_campaign_results'.
    """
    ti = context['ti']
    customer_segments = ti.xcom_pull(task_ids='load_customer_segment_csv', key='customer_segments')
    
    if not customer_segments:
        raise ValueError("No customer segments found for SMS campaign")
    
    try:
        sms_service_url = Variable.get("sms_service_url", default_var="http://localhost:8000/sms")
        payload = {
            "campaign_id": "multi_channel_2024",
            "messages": [
                {
                    "to": segment.get('phone'),
                    "body": "Check out our latest offers!"
                }
                for segment in customer_segments
                if segment.get('phone')
            ]
        }
        
        # Simulate API call (commented for safety)
        # response = requests.post(sms_service_url, json=payload, timeout=30)
        # response.raise_for_status()
        
        valid_recipients = len([s for s in customer_segments if s.get('phone')])
        logging.info(f"SMS campaign dispatched to {valid_recipients} recipients")
        results = {
            "status": "success",
            "recipients_count": valid_recipients,
            "campaign_type": "sms"
        }
        ti.xcom_push(key='sms_campaign_results', value=results)
        
    except Exception as e:
        logging.error(f"SMS campaign failed: {str(e)}")
        raise

def send_push_notification(**context):
    """
    Send push notification campaign via HTTP API.
    Pulls 'customer_segments' from XCom.
    Pushes results to XCom key 'push_notification_campaign_results'.
    """
    ti = context['ti']
    customer_segments = ti.xcom_pull(task_ids='load_customer_segment_csv', key='customer_segments')
    
    if not customer_segments:
        raise ValueError("No customer segments found for push notification campaign")
    
    try:
        push_service_url = Variable.get("push_service_url", default_var="http://localhost:8000/push")
        payload = {
            "campaign_id": "multi_channel_2024",
            "notifications": [
                {
                    "device_token": segment.get('device_token'),
                    "title": "Special Offer!",
                    "body": "Don't miss our latest deals."
                }
                for segment in customer_segments
                if segment.get('device_token')
            ]
        }
        
        # Simulate API call (commented for safety)
        # response = requests.post(push_service_url, json=payload, timeout=30)
        # response.raise_for_status()
        
        valid_recipients = len([s for s in customer_segments if s.get('device_token')])
        logging.info(f"Push notification campaign dispatched to {valid_recipients} recipients")
        results = {
            "status": "success",
            "recipients_count": valid_recipients,
            "campaign_type": "push"
        }
        ti.xcom_push(key='push_notification_campaign_results', value=results)
        
    except Exception as e:
        logging.error(f"Push notification campaign failed: {str(e)}")
        raise

with DAG(
    dag_id='multi_channel_marketing_campaign',
    description='Multi-channel marketing campaign with fan-out pattern',
    schedule_interval='@daily',
    start_date=datetime(2024, 1, 1),
    catchup=False,
    default_args=default_args,
    tags=['marketing', 'fan-out', 'multi-channel'],
    doc_md="""
    ### Multi-Channel Marketing Campaign DAG
    Loads customer segment data and triggers parallel email, SMS, and push campaigns.
    
    **Topology**: Fan-out only (no reconvergence)
    
    **External Systems**:
    - Filesystem: Customer segment CSV source
    - Email: Email campaign delivery service
    - HTTP API: SMS delivery service
    - HTTP API: Push notification service
    
    **Data Flow**:
    1. `load_customer_segment_csv` → `customer_segments` (XCom)
    2. `customer_segments` → parallel campaign tasks
    3. Each campaign pushes results to separate XCom keys
    """
) as dag:

    load_task = PythonOperator(
        task_id='load_customer_segment_csv',
        python_callable=load_customer_segment_csv,
        retries=2,
        retry_delay=timedelta(minutes=5),
    )

    email_task = PythonOperator(
        task_id='send_email_campaign',
        python_callable=send_email_campaign,
        retries=2,
        retry_delay=timedelta(minutes=5),
    )

    sms_task = PythonOperator(
        task_id='send_sms_campaign',
        python_callable=send_sms_campaign,
        retries=2,
        retry_delay=timedelta(minutes=5),
    )

    push_task = PythonOperator(
        task_id='send_push_notification',
        python_callable=send_push_notification,
        retries=2,
        retry_delay=timedelta(minutes=5),
    )

    load_task >> [email_task, sms_task, push_task]