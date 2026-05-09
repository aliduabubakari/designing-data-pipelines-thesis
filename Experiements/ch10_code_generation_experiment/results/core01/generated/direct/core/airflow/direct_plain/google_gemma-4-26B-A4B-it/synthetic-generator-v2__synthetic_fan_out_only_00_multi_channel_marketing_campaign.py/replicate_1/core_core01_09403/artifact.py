from datetime import datetime, timedelta
from airflow import DAG
from airflow.operators.python import PythonOperator

# Default arguments for the DAG
default_args = {
    'owner': 'marketing_team',
    'depends_on_past': False,
    'email_on_failure': False,
    'email_on_retry': False,
    'retries': 2,
    'retry_delay': timedelta(minutes=5),
}

def load_customer_segment_csv_func(**kwargs):
    """
    Loads customer segment data from a CSV file.
    In a real scenario, this would read from a filesystem or S3.
    """
    print("Loading customer segment data from CSV...")
    # Simulating data loading
    customer_segments = {"segment_id": "premium_users", "count": 1500}
    print(f"Successfully loaded: {customer_segments}")
    return customer_segments

def send_email_campaign_func(**kwargs):
    """
    Sends the email campaign to the selected segment via email service.
    """
    ti = kwargs['ti']
    customer_segments = ti.xcom_pull(task_ids='load_customer_segment_csv')
    print(f"Sending email campaign to segment: {customer_segments}")
    # Simulating email service interaction
    print("Email campaign results: SUCCESS")
    return "email_campaign_results_ok"

def send_sms_campaign_func(**kwargs):
    """
    Sends the SMS campaign to the selected segment via SMS API.
    """
    ti = kwargs['ti']
    customer_segments = ti.xcom_pull(task_ids='load_customer_segment_csv')
    print(f"Sending SMS campaign to segment: {customer_segments}")
    # Simulating HTTP API interaction
    print("SMS campaign results: SUCCESS")
    return "sms_campaign_results_ok"

def send_push_notification_func(**kwargs):
    """
    Sends the push-notification campaign to the selected segment via push-notification API.
    """
    ti = kwargs['ti']
    customer_segments = ti.xcom_pull(task_ids='load_customer_segment_csv')
    print(f"Sending push notification to segment: {customer_segments}")
    # Simulating HTTP API interaction
    print("Push notification campaign results: SUCCESS")
    return "push_notification_campaign_results_ok"

with DAG(
    dag_id='multi_channel_marketing_campaign',
    default_args=default_args,
    description='Load customer-segment data and trigger parallel email, SMS, and push-notification campaigns.',
    schedule_interval='@daily',
    start_date=datetime(2024, 1, 1),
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

    # Define the fan-out topology
    load_customer_segment_csv >> [
        send_email_campaign,
        send_sms_campaign,
        send_push_notification
    ]