"""
Multi-Channel Marketing Campaign DAG

Pipeline ID: synthetic-generator-v2__synthetic_fan_out_only_00_multi_channel_marketing_campaign.py
Purpose: Load customer-segment data and trigger parallel email, SMS, and push-notification campaigns.
"""

from datetime import datetime, timedelta
from airflow import DAG
from airflow.operators.python import PythonOperator


default_args = {
    'owner': 'airflow',
    'depends_on_past': False,
    'retries': 2,
    'retry_delay': timedelta(minutes=5),
}


def load_customer_segment_csv(**context):
    """
    Load customer segment data from CSV file.
    
    Returns customer_segments dataset for downstream campaign tasks.
    """
    customer_segments = {
        'segment_id': 'default_segment',
        'customers': [],
        'loaded_at': datetime.utcnow().isoformat()
    }
    context['ti'].xcom_push(key='customer_segments', value=customer_segments)
    return customer_segments


def send_email_campaign(**context):
    """
    Send email campaign to the selected customer segment.
    
    Integrates with email service to deliver campaign content.
    """
    customer_segments = context['ti'].xcom_pull(
        task_ids='load_customer_segment_csv',
        key='customer_segments'
    )
    
    email_campaign_results = {
        'campaign_type': 'email',
        'segment_id': customer_segments.get('segment_id', 'unknown'),
        'sent_count': 0,
        'status': 'completed',
        'timestamp': datetime.utcnow().isoformat()
    }
    
    context['ti'].xcom_push(key='email_campaign_results', value=email_campaign_results)
    return email_campaign_results


def send_sms_campaign(**context):
    """
    Send SMS campaign to the selected customer segment.
    
    Integrates with SMS delivery service via HTTP API.
    """
    customer_segments = context['ti'].xcom_pull(
        task_ids='load_customer_segment_csv',
        key='customer_segments'
    )
    
    sms_campaign_results = {
        'campaign_type': 'sms',
        'segment_id': customer_segments.get('segment_id', 'unknown'),
        'sent_count': 0,
        'status': 'completed',
        'timestamp': datetime.utcnow().isoformat()
    }
    
    context['ti'].xcom_push(key='sms_campaign_results', value=sms_campaign_results)
    return sms_campaign_results


def send_push_notification(**context):
    """
    Send push notification campaign to the selected customer segment.
    
    Integrates with push-notification delivery service via HTTP API.
    """
    customer_segments = context['ti'].xcom_pull(
        task_ids='load_customer_segment_csv',
        key='customer_segments'
    )
    
    push_notification_campaign_results = {
        'campaign_type': 'push_notification',
        'segment_id': customer_segments.get('segment_id', 'unknown'),
        'sent_count': 0,
        'status': 'completed',
        'timestamp': datetime.utcnow().isoformat()
    }
    
    context['ti'].xcom_push(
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