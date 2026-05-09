import logging
from datetime import datetime, timedelta
from airflow import DAG
from airflow.operators.python import PythonOperator

# Setup logging for the campaign activities
logger = logging.getLogger("airflow.task")

def load_customer_segment_csv(**kwargs):
    """
    Objective: Load customer segment data from CSV.
    Integration: filesystem
    """
    logger.info("Loading customer segment data from filesystem...")
    # Mocking the loading of customer_segment_csv
    customer_segments = [
        {"id": 1, "email": "user1@example.com", "phone": "+123456789", "device_token": "token_a"},
        {"id": 2, "email": "user2@example.com", "phone": "+987654321", "device_token": "token_b"},
    ]
    logger.info(f"Successfully loaded {len(customer_segments)} customer segments.")
    return customer_segments

def send_email_campaign(**kwargs):
    """
    Objective: Send the email campaign to the selected segment.
    Integration: email service
    """
    ti = kwargs['ti']
    customer_segments = ti.xcom_pull(task_ids='load_customer_segment_csv')
    
    if not customer_segments:
        raise ValueError("No customer segments found to process for email campaign.")
    
    logger.info("Initiating email campaign delivery...")
    for customer in customer_segments:
        logger.info(f"Sending email to {customer['email']}")
    
    results = {"status": "success", "count": len(customer_segments)}
    logger.info(f"Email campaign completed: {results}")
    return results

def send_sms_campaign(**kwargs):
    """
    Objective: Send the SMS campaign to the selected segment.
    Integration: SMS API (http_request)
    """
    ti = kwargs['ti']
    customer_segments = ti.xcom_pull(task_ids='load_customer_segment_csv')
    
    if not customer_segments:
        raise ValueError("No customer segments found to process for SMS campaign.")
    
    logger.info("Initiating SMS campaign delivery via HTTP API...")
    for customer in customer_segments:
        logger.info(f"Sending SMS to {customer['phone']}")
    
    results = {"status": "success", "count": len(customer_segments)}
    logger.info(f"SMS campaign completed: {results}")
    return results

def send_push_notification(**kwargs):
    """
    Objective: Send the push-notification campaign to the selected segment.
    Integration: push-notification API (http_request)
    """
    ti = kwargs['ti']
    customer_segments = ti.xcom_pull(task_ids='load_customer_segment_csv')
    
    if not customer_segments:
        raise ValueError("No customer segments found to process for push notifications.")
    
    logger.info("Initiating push notification delivery via HTTP API...")
    for customer in customer_segments:
        logger.info(f"Sending push notification to device {customer['device_token']}")
    
    results = {"status": "success", "count": len(customer_segments)}
    logger.info(f"Push notification campaign completed: {results}")
    return results

default_args = {
    'owner': 'marketing',
    'depends_on_past': False,
    'start_date': datetime(2024, 1, 1),
    'email_on_failure': False,
    'email_on_retry': False,
    'retries': 2,
    'retry_delay': timedelta(minutes=5),
}

with DAG(
    dag_id='synthetic-generator-v2__synthetic_fan_out_only_00_multi_channel_marketing_campaign',
    default_args=default_args,
    description='Load customer-segment data and trigger parallel email, SMS, and push-notification campaigns',
    schedule_interval='@daily',
    catchup=False,
    tags=['marketing', 'fan_out'],
) as dag:

    load_customer_segment_csv_task = PythonOperator(
        task_id='load_customer_segment_csv',
        python_callable=load_customer_segment_csv,
    )

    send_email_campaign_task = PythonOperator(
        task_id='send_email_campaign',
        python_callable=send_email_campaign,
    )

    send_sms_campaign_task = PythonOperator(
        task_id='send_sms_campaign',
        python_callable=send_sms_campaign,
    )

    send_push_notification_task = PythonOperator(
        task_id='send_push_notification',
        python_callable=send_push_notification,
    )

    # Topology: Fan-out pattern
    load_customer_segment_csv_task >> [
        send_email_campaign_task,
        send_sms_campaign_task,
        send_push_notification_task
    ]