import json
import logging
from datetime import datetime, timedelta
from typing import Any, Dict, List

from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.utils.dates import days_ago

logger = logging.getLogger(__name__)

# Default arguments for the DAG
default_args = {
    'owner': 'airflow',
    'depends_on_past': False,
    'email_on_failure': False,
    'email_on_retry': False,
    'retries': 2,
    'retry_delay': timedelta(minutes=5),
}

# Define the DAG
with DAG(
    dag_id='multi_channel_marketing_campaign',
    default_args=default_args,
    description='Load customer-segment data and trigger parallel email, SMS, and push-notification campaigns.',
    schedule_interval='@daily',
    start_date=days_ago(1),
    catchup=False,
    tags=['marketing', 'batch', 'fan_out_only'],
) as dag:

    # Step 1: Load customer segment data from CSV
    def load_customer_segment_csv(**kwargs) -> List[Dict[str, Any]]:
        """
        Simulate loading customer segment data from a CSV file.
        In a real scenario, this would read from a file path.
        """
        # Placeholder for CSV file path; assume it's provided via Airflow Variable or XCom
        csv_file_path = '/path/to/customer_segment.csv'  # Should be configured externally
        logger.info(f"Loading customer segment data from {csv_file_path}")
        # Simulate data loading
        customer_segments = [
            {'customer_id': 1, 'email': 'customer1@example.com', 'phone': '+1234567890', 'device_token': 'token1'},
            {'customer_id': 2, 'email': 'customer2@example.com', 'phone': '+0987654321', 'device_token': 'token2'},
        ]
        logger.info(f"Loaded {len(customer_segments)} customer segments")
        return customer_segments

    load_customer_segment_csv_task = PythonOperator(
        task_id='load_customer_segment_csv',
        python_callable=load_customer_segment_csv,
        retries=2,
        retry_delay=timedelta(minutes=5),
    )

    # Step 2: Send email campaign
    def send_email_campaign(**kwargs) -> str:
        """
        Simulate sending an email campaign.
        In a real scenario, this would integrate with an email service.
        """
        ti = kwargs['ti']
        customer_segments = ti.xcom_pull(task_ids='load_customer_segment_csv')
        logger.info(f"Sending email campaign to {len(customer_segments)} customers")
        # Simulate email sending
        for segment in customer_segments:
            logger.debug(f"Sending email to {segment['email']}")
        email_campaign_results = f"Email campaign sent to {len(customer_segments)} customers"
        logger.info(email_campaign_results)
        return email_campaign_results

    send_email_campaign_task = PythonOperator(
        task_id='send_email_campaign',
        python_callable=send_email_campaign,
        retries=2,
        retry_delay=timedelta(minutes=5),
    )

    # Step 3: Send SMS campaign
    def send_sms_campaign(**kwargs) -> str:
        """
        Simulate sending an SMS campaign via HTTP API.
        In a real scenario, this would make HTTP requests to an SMS service.
        """
        ti = kwargs['ti']
        customer_segments = ti.xcom_pull(task_ids='load_customer_segment_csv')
        logger.info(f"Sending SMS campaign to {len(customer_segments)} customers")
        # Simulate SMS sending via HTTP API
        for segment in customer_segments:
            logger.debug(f"Sending SMS to {segment['phone']}")
        sms_campaign_results = f"SMS campaign sent to {len(customer_segments)} customers"
        logger.info(sms_campaign_results)
        return sms_campaign_results

    send_sms_campaign_task = PythonOperator(
        task_id='send_sms_campaign',
        python_callable=send_sms_campaign,
        retries=2,
        retry_delay=timedelta(minutes=5),
    )

    # Step 4: Send push notification campaign
    def send_push_notification(**kwargs) -> str:
        """
        Simulate sending a push notification campaign via HTTP API.
        In a real scenario, this would make HTTP requests to a push notification service.
        """
        ti = kwargs['ti']
        customer_segments = ti.xcom_pull(task_ids='load_customer_segment_csv')
        logger.info(f"Sending push notification campaign to {len(customer_segments)} customers")
        # Simulate push notification sending via HTTP API
        for segment in customer_segments:
            logger.debug(f"Sending push notification to device token {segment['device_token']}")
        push_notification_campaign_results = f"Push notification campaign sent to {len(customer_segments)} customers"
        logger.info(push_notification_campaign_results)
        return push_notification_campaign_results

    send_push_notification_task = PythonOperator(
        task_id='send_push_notification',
        python_callable=send_push_notification,
        retries=2,
        retry_delay=timedelta(minutes=5),
    )

    # Define task dependencies
    load_customer_segment_csv_task >> [send_email_campaign_task, send_sms_campaign_task, send_push_notification_task]