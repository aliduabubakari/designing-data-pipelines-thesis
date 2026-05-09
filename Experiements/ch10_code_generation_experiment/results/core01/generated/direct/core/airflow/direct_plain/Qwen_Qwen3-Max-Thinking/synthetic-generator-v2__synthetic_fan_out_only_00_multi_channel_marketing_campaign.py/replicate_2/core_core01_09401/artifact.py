from datetime import datetime, timedelta
from airflow import DAG
from airflow.operators.python import PythonOperator

# Define default arguments
default_args = {
    'owner': 'marketing_team',
    'retries': 2,
    'retry_delay': timedelta(minutes=5),
    'start_date': datetime(2024, 1, 1),
}

# Define the DAG
dag = DAG(
    dag_id='multi_channel_marketing_campaign',
    default_args=default_args,
    schedule_interval='@daily',
    catchup=False,
    description='Load customer-segment data and trigger parallel email, SMS, and push-notification campaigns.',
    tags=['marketing', 'fan_out_only'],
)


def load_customer_segment_csv(**context):
    """
    Load customer segment data from CSV.
    In a real implementation, this would read from a file path,
    parse the CSV, and push the data to XCom or a data store.
    """
    # Placeholder: simulate loading data
    customer_segments = {
        'segment_a': ['user1@example.com', '+1234567890', 'device_token_1'],
        'segment_b': ['user2@example.com', '+0987654321', 'device_token_2'],
    }
    context['ti'].xcom_push(key='customer_segments', value=customer_segments)


def send_email_campaign(**context):
    """
    Send email campaign using loaded customer segments.
    """
    customer_segments = context['ti'].xcom_pull(key='customer_segments', task_ids='load_customer_segment_csv')
    # Placeholder: simulate sending emails
    print(f"Sending email campaign to segments: {list(customer_segments.keys())}")


def send_sms_campaign(**context):
    """
    Send SMS campaign using loaded customer segments.
    """
    customer_segments = context['ti'].xcom_pull(key='customer_segments', task_ids='load_customer_segment_csv')
    # Placeholder: simulate sending SMS
    print(f"Sending SMS campaign to segments: {list(customer_segments.keys())}")


def send_push_notification(**context):
    """
    Send push notification campaign using loaded customer segments.
    """
    customer_segments = context['ti'].xcom_pull(key='customer_segments', task_ids='load_customer_segment_csv')
    # Placeholder: simulate sending push notifications
    print(f"Sending push notification campaign to segments: {list(customer_segments.keys())}")


# Define tasks
load_task = PythonOperator(
    task_id='load_customer_segment_csv',
    python_callable=load_customer_segment_csv,
    dag=dag,
)

email_task = PythonOperator(
    task_id='send_email_campaign',
    python_callable=send_email_campaign,
    dag=dag,
)

sms_task = PythonOperator(
    task_id='send_sms_campaign',
    python_callable=send_sms_campaign,
    dag=dag,
)

push_task = PythonOperator(
    task_id='send_push_notification',
    python_callable=send_push_notification,
    dag=dag,
)

# Set dependencies: fan-out from load task to all campaign tasks
load_task >> [email_task, sms_task, push_task]