import pendulum
from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.operators.dummy import DummyOperator
from datetime import datetime, timedelta

def load_customer_segment_csv():
    """
    Load customer segment data from CSV.
    In a real scenario, this would read from a file path or XCom.
    """
    # Simulate loading data; in practice, you would read from a file or database.
    import pandas as pd
    # Example: df = pd.read_csv('/path/to/customer_segment_csv')
    # For demonstration, we return a dummy dataset.
    customer_segments = [
        {"customer_id": 1, "email": "user1@example.com", "phone": "+1234567890", "device_token": "token1"},
        {"customer_id": 2, "email": "user2@example.com", "phone": "+0987654321", "device_token": "token2"}
    ]
    return customer_segments

def send_email_campaign(**context):
    """
    Send email campaign to the loaded customer segments.
    """
    customer_segments = context['ti'].xcom_pull(task_ids='load_customer_segment_csv')
    # Simulate sending emails; in practice, integrate with an email service.
    for segment in customer_segments:
        print(f"Sending email to {segment['email']}")
    return {"status": "success", "sent_to": len(customer_segments)}

def send_sms_campaign(**context):
    """
    Send SMS campaign to the loaded customer segments.
    """
    customer_segments = context['ti'].xcom_pull(task_ids='load_customer_segment_csv')
    # Simulate sending SMS; in practice, call an HTTP API.
    for segment in customer_segments:
        print(f"Sending SMS to {segment['phone']}")
    return {"status": "success", "sent_to": len(customer_segments)}

def send_push_notification(**context):
    """
    Send push notification campaign to the loaded customer segments.
    """
    customer_segments = context['ti'].xcom_pull(task_ids='load_customer_segment_csv')
    # Simulate sending push notifications; in practice, call an HTTP API.
    for segment in customer_segments:
        print(f"Sending push notification to device token {segment['device_token']}")
    return {"status": "success", "sent_to": len(customer_segments)}

default_args = {
    'owner': 'airflow',
    'depends_on_past': False,
    'start_date': pendulum.datetime(2024, 1, 1, tz="UTC"),
    'retries': 2,
    'retry_delay': timedelta(minutes=5),
    'email_on_failure': False,
    'email_on_retry': False,
}

with DAG(
    dag_id='multi_channel_marketing_campaign',
    default_args=default_args,
    description='Load customer segment data and trigger parallel email, SMS, and push notification campaigns.',
    schedule_interval='@daily',
    catchup=False,
    tags=['marketing', 'fan_out'],
) as dag:

    start = DummyOperator(task_id='start')

    load_customer_segment_csv_task = PythonOperator(
        task_id='load_customer_segment_csv',
        python_callable=load_customer_segment_csv,
        retries=2,
        retry_delay=timedelta(minutes=5),
    )

    send_email_campaign_task = PythonOperator(
        task_id='send_email_campaign',
        python_callable=send_email_campaign,
        retries=2,
        retry_delay=timedelta(minutes=5),
    )

    send_sms_campaign_task = PythonOperator(
        task_id='send_sms_campaign',
        python_callable=send_sms_campaign,
        retries=2,
        retry_delay=timedelta(minutes=5),
    )

    send_push_notification_task = PythonOperator(
        task_id='send_push_notification',
        python_callable=send_push_notification,
        retries=2,
        retry_delay=timedelta(minutes=5),
    )

    end = DummyOperator(task_id='end')

    # Define dependencies
    start >> load_customer_segment_csv_task
    load_customer_segment_csv_task >> [send_email_campaign_task, send_sms_campaign_task, send_push_notification_task]
    [send_email_campaign_task, send_sms_campaign_task, send_push_notification_task] >> end