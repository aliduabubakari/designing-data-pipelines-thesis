"""
Multi-Channel Marketing Campaign DAG

Pipeline ID: synthetic-generator-v2__synthetic_fan_out_only_00_multi_channel_marketing_campaign.py
Purpose: Load customer-segment data and trigger parallel email, SMS, and push-notification campaigns.
Topology: Fan-out pattern with no reconvergence.
"""

from datetime import datetime, timedelta
from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.sensors.filesystem import FileSensor

# Default arguments matching the pipeline specification
default_args = {
    'owner': 'marketing',
    'depends_on_past': False,
    'retries': 2,
    'retry_delay': timedelta(minutes=5),
}

# File path for customer segment CSV (configurable via Airflow variable in production)
CUSTOMER_SEGMENT_CSV_PATH = '/data/customer_segment.csv'


def load_customer_segment_csv(**context):
    """
    Load customer segment data from CSV file.
    
    Reads the customer segment CSV and pushes the dataset to XCom
    for downstream campaign tasks.
    """
    import csv
    import os
    
    csv_path = CUSTOMER_SEGMENT_CSV_PATH
    
    customer_segments = []
    
    if os.path.exists(csv_path):
        with open(csv_path, 'r', encoding='utf-8') as f:
            reader = csv.DictReader(f)
            customer_segments = list(reader)
    else:
        # Log warning but continue with empty dataset for robustness
        print(f"Warning: CSV file not found at {csv_path}")
    
    # Push to XCom for downstream tasks
    context['ti'].xcom_push(key='customer_segments', value=customer_segments)
    
    print(f"Loaded {len(customer_segments)} customer segments")
    return customer_segments


def send_email_campaign(**context):
    """
    Send email campaign to the selected customer segment.
    
    Integrates with email service to deliver campaign messages.
    """
    ti = context['ti']
    
    # Pull customer segments from upstream task
    customer_segments = ti.xcom_pull(
        task_ids='load_customer_segment_csv',
        key='customer_segments'
    )
    
    if customer_segments is None:
        customer_segments = ti.xcom_pull(task_ids='load_customer_segment_csv')
    
    segment_count = len(customer_segments) if customer_segments else 0
    
    # Email campaign delivery logic
    # In production, integrate with email service (e.g., SendGrid, AWS SES)
    email_campaign_results = {
        'total_recipients': segment_count,
        'emails_sent': segment_count,
        'status': 'completed',
        'channel': 'email',
        'timestamp': datetime.utcnow().isoformat()
    }
    
    # Simulate email sending for each segment member
    for segment in (customer_segments or []):
        # Email service integration would go here
        pass
    
    ti.xcom_push(key='email_campaign_results', value=email_campaign_results)
    
    print(f"Email campaign completed: {segment_count} emails sent")
    return email_campaign_results


def send_sms_campaign(**context):
    """
    Send SMS campaign to the selected customer segment.
    
    Integrates with SMS delivery service via HTTP API.
    """
    ti = context['ti']
    
    # Pull customer segments from upstream task
    customer_segments = ti.xcom_pull(
        task_ids='load_customer_segment_csv',
        key='customer_segments'
    )
    
    if customer_segments is None:
        customer_segments = ti.xcom_pull(task_ids='load_customer_segment_csv')
    
    segment_count = len(customer_segments) if customer_segments else 0
    
    # SMS campaign delivery logic
    # In production, integrate with SMS API (e.g., Twilio, AWS SNS)
    sms_campaign_results = {
        'total_recipients': segment_count,
        'sms_sent': segment_count,
        'status': 'completed',
        'channel': 'sms',
        'timestamp': datetime.utcnow().isoformat()
    }
    
    # Simulate SMS sending for each segment member
    for segment in (customer_segments or []):
        # SMS API integration would go here
        pass
    
    ti.xcom_push(key='sms_campaign_results', value=sms_campaign_results)
    
    print(f"SMS campaign completed: {segment_count} messages sent")
    return sms_campaign_results


def send_push_notification(**context):
    """
    Send push notification campaign to the selected customer segment.
    
    Integrates with push notification delivery service via HTTP API.
    """
    ti = context['ti']
    
    # Pull customer segments from upstream task
    customer_segments = ti.xcom_pull(
        task_ids='load_customer_segment_csv',
        key='customer_segments'
    )
    
    if customer_segments is None:
        customer_segments = ti.xcom_pull(task_ids='load_customer_segment_csv')
    
    segment_count = len(customer_segments) if customer_segments else 0
    
    # Push notification campaign delivery logic
    # In production, integrate with push notification API (e.g., Firebase, AWS SNS)
    push_notification_campaign_results = {
        'total_recipients': segment_count,
        'notifications_sent': segment_count,
        'status': 'completed',
        'channel': 'push_notification',
        'timestamp': datetime.utcnow().isoformat()
    }
    
    # Simulate push notification sending for each segment member
    for segment in (customer_segments or []):
        # Push notification API integration would go here
        pass
    
    ti.xcom_push(
        key='push_notification_campaign_results',
        value=push_notification_campaign_results
    )
    
    print(f"Push notification campaign completed: {segment_count} notifications sent")
    return push_notification_campaign_results


# DAG definition
with DAG(
    dag_id='multi_channel_marketing_campaign',
    schedule_interval='@daily',
    start_date=datetime(2024, 1, 1),
    catchup=False,
    default_args=default_args,
    description=(
        'Load customer-segment data and trigger parallel email, SMS, '
        'and push-notification campaigns.'
    ),
    tags=['marketing', 'campaign', 'fan-out', 'multi-channel'],
) as dag:
    
    # Sensor to wait for customer segment CSV file availability
    wait_for_customer_segment_file = FileSensor(
        task_id='wait_for_customer_segment_file',
        filepath=CUSTOMER_SEGMENT_CSV_PATH,
        fs_conn_id='fs_default',
        poke_interval=60,
        timeout=600,
        mode='poke',
    )
    
    # Task 1: Load customer segment CSV
    load_customer_segment_csv_task = PythonOperator(
        task_id='load_customer_segment_csv',
        python_callable=load_customer_segment_csv,
    )
    
    # Task 2: Send email campaign (parallel branch)
    send_email_campaign_task = PythonOperator(
        task_id='send_email_campaign',
        python_callable=send_email_campaign,
    )
    
    # Task 3: Send SMS campaign (parallel branch)
    send_sms_campaign_task = PythonOperator(
        task_id='send_sms_campaign',
        python_callable=send_sms_campaign,
    )
    
    # Task 4: Send push notification (parallel branch)
    send_push_notification_task = PythonOperator(
        task_id='send_push_notification',
        python_callable=send_push_notification,
    )
    
    # Define dependencies - fan-out pattern
    # FileSensor -> Load CSV -> [Email, SMS, Push] (parallel execution)
    wait_for_customer_segment_file >> load_customer_segment_csv_task
    load_customer_segment_csv_task >> [
        send_email_campaign_task,
        send_sms_campaign_task,
        send_push_notification_task
    ]