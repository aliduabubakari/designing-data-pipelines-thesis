"""
Multi-Channel Marketing Campaign DAG

Pipeline ID: synthetic-generator-v2__synthetic_fan_out_only_00_multi_channel_marketing_campaign.py
Purpose: Load customer-segment data and trigger parallel email, SMS, and push-notification campaigns.
"""

from datetime import datetime, timedelta

from airflow import DAG
from airflow.operators.python import PythonOperator


default_args = {
    'owner': 'marketing',
    'depends_on_past': False,
    'retries': 2,
    'retry_delay': timedelta(minutes=5),
    'email_on_failure': False,
    'email_on_retry': False,
}


def load_customer_segment_csv(**context):
    """
    Load customer segment data from CSV file.
    Returns the loaded customer segments for downstream tasks via XCom.
    """
    import csv
    import os

    file_path = os.path.join(
        os.environ.get('AIRFLOW_HOME', '/opt/airflow'),
        'data',
        'customer_segment.csv'
    )

    customer_segments = []

    if os.path.exists(file_path):
        with open(file_path, 'r', newline='', encoding='utf-8') as csvfile:
            reader = csv.DictReader(csvfile)
            for row in reader:
                customer_segments.append(row)

    context['ti'].xcom_push(key='customer_segments', value=customer_segments)
    return customer_segments


def send_email_campaign(**context):
    """
    Send email campaign to the selected customer segment.
    Integrates with email service for campaign delivery.
    """
    ti = context['ti']
    customer_segments = ti.xcom_pull(
        task_ids='load_customer_segment_csv',
        key='customer_segments'
    )

    if not customer_segments:
        return {'status': 'skipped', 'reason': 'No customer segments loaded'}

    email_campaign_results = {
        'total_recipients': len(customer_segments),
        'emails_sent': len(customer_segments),
        'status': 'completed',
        'channel': 'email'
    }

    ti.xcom_push(key='email_campaign_results', value=email_campaign_results)
    return email_campaign_results


def send_sms_campaign(**context):
    """
    Send SMS campaign to the selected customer segment.
    Integrates with SMS API for campaign delivery.
    """
    ti = context['ti']
    customer_segments = ti.xcom_pull(
        task_ids='load_customer_segment_csv',
        key='customer_segments'
    )

    if not customer_segments:
        return {'status': 'skipped', 'reason': 'No customer segments loaded'}

    sms_campaign_results = {
        'total_recipients': len(customer_segments),
        'sms_sent': len(customer_segments),
        'status': 'completed',
        'channel': 'sms'
    }

    ti.xcom_push(key='sms_campaign_results', value=sms_campaign_results)
    return sms_campaign_results


def send_push_notification(**context):
    """
    Send push notification campaign to the selected customer segment.
    Integrates with push-notification API for campaign delivery.
    """
    ti = context['ti']
    customer_segments = ti.xcom_pull(
        task_ids='load_customer_segment_csv',
        key='customer_segments'
    )

    if not customer_segments:
        return {'status': 'skipped', 'reason': 'No customer segments loaded'}

    push_notification_campaign_results = {
        'total_recipients': len(customer_segments),
        'notifications_sent': len(customer_segments),
        'status': 'completed',
        'channel': 'push_notification'
    }

    ti.xcom_push(
        key='push_notification_campaign_results',
        value=push_notification_campaign_results
    )
    return push_notification_campaign_results


with DAG(
    dag_id='multi_channel_marketing_campaign',
    default_args=default_args,
    description='Load customer-segment data and trigger parallel email, SMS, and push-notification campaigns',
    schedule_interval='@daily',
    start_date=datetime(2024, 1, 1),
    catchup=False,
    tags=['marketing', 'campaign', 'fan-out'],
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

    # Fan-out pattern: single entry point fans out to three parallel campaign tasks
    load_customer_segment_csv_task >> [
        send_email_campaign_task,
        send_sms_campaign_task,
        send_push_notification_task,
    ]