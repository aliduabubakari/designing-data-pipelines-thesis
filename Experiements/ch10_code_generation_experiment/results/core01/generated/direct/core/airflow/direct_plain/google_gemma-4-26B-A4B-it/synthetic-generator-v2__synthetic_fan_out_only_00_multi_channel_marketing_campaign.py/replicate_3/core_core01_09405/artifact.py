from datetime import datetime, timedelta
from airflow import DAG
from airflow.operators.python import PythonOperator

# Default arguments as per pipeline description
default_args = {
    'owner': 'marketing',
    'depends_on_past': False,
    'start_date': datetime(2024, 1, 1),
    'retries': 2,
    'retry_delay': timedelta(minutes=5),
}

def load_customer_segment_csv_func(**kwargs):
    """
    Objective: Load customer segment data from CSV.
    Mechanism: python_callable
    """
    # In a real scenario, this would read from a filesystem/S3/GCS
    print("Loading customer segment data from customer_segment_csv...")
    customer_segments = {"segment_id": "premium_users", "count": 1500}
    # Push to XCom for downstream tasks
    kwargs['ti'].xcom_push(key='customer_segments', value=customer_segments)
    return customer_segments

def send_email_campaign_func(**kwargs):
    """
    Objective: Send the email campaign to the selected segment.
    Mechanism: python_callable (Email service integration)
    """
    ti = kwargs['ti']
    customer_segments = ti.xcom_pull(task_ids='load_customer_segment_csv', key='customer_segments')
    print(f"Sending email campaign to segment: {customer_segments}")
    # Simulate email service interaction
    email_campaign_results = {"status": "success", "sent_count": customer_segments['count']}
    return email_campaign_results

def send_sms_campaign_func(**kwargs):
    """
    Objective: Send the SMS campaign to the selected segment.
    Mechanism: python_callable (SMS API integration)
    """
    ti = kwargs['ti']
    customer_segments = ti.xcom_pull(task_ids='load_customer_segment_csv', key='customer_segments')
    print(f"Sending SMS campaign via API to segment: {customer_segments}")
    # Simulate SMS API interaction
    sms_campaign_results = {"status": "success", "sent_count": customer_segments['count']}
    return sms_campaign_results

def send_push_notification_func(**kwargs):
    """
    Objective: Send the push-notification campaign to the selected segment.
    Mechanism: python_callable (Push-notification API integration)
    """
    ti = kwargs['ti']
    customer_segments = ti.xcom_pull(task_ids='load_customer_segment_csv', key='customer_segments')
    print(f"Sending push notification via API to segment: {customer_segments}")
    # Simulate Push API interaction
    push_notification_campaign_results = {"status": "success", "sent_count": customer_segments['count']}
    return push_notification_campaign_results

with DAG(
    dag_id='multi_channel_marketing_campaign',
    default_args=default_args,
    description='Load customer-segment data and trigger parallel email, SMS, and push-notification campaigns.',
    schedule_interval='@daily',
    catchup=False,
    tags=['marketing', 'fan_out'],
) as dag:

    load_customer_segment_csv = PythonOperator(
        task_id='load_customer_segment_csv',
        python_callable=load_customer_segment_csv_func,
    )

    send_email_campaign = PythonOperator(
        task_id='send_email_campaign',
        python_callable=send_email_campaign_func,
    )

    send_sms_campaign = PythonOperator(
        task_id='send_sms_campaign',
        python_callable=send_sms_campaign_func,
    )

    send_push_notification = PythonOperator(
        task_id='send_push_notification',
        python_callable=send_push_notification_func,
    )

    # Topology pattern: fan_out_only
    # load_customer_segment_csv -> send_email_campaign
    # load_customer_segment_csv -> send_sms_campaign
    # load_customer_segment_csv -> send_push_notification
    load_customer_segment_csv >> [
        send_email_campaign,
        send_sms_campaign,
        send_push_notification
    ]