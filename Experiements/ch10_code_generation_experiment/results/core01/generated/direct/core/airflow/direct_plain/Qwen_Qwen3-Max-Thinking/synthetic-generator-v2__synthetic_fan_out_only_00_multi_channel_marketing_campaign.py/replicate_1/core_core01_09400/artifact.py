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

# Define the DAG
with DAG(
    dag_id='multi_channel_marketing_campaign',
    default_args=default_args,
    description='Load customer-segment data and trigger parallel email, SMS, and push-notification campaigns.',
    schedule_interval='@daily',
    start_date=datetime(2024, 1, 1),
    catchup=False,
    tags=['marketing', 'fan_out_only'],
) as dag:

    def load_customer_segment_csv():
        """
        Load customer segment data from CSV.
        In a real implementation, this would read from a file path,
        parse the CSV, and return or store the data (e.g., in XCom or a database).
        """
        # Placeholder: simulate loading
        customer_segments = {
            'segment_a': ['user1@example.com', '+1234567890', 'device_token_1'],
            'segment_b': ['user2@example.com', '+0987654321', 'device_token_2'],
        }
        return customer_segments

    def send_email_campaign(**context):
        """
        Send email campaign using loaded customer segments.
        """
        customer_segments = context['ti'].xcom_pull(task_ids='load_customer_segment_csv')
        # Placeholder: simulate email sending
        print(f"Sending email campaign to segments: {list(customer_segments.keys())}")
        return "email_campaign_results"

    def send_sms_campaign(**context):
        """
        Send SMS campaign using loaded customer segments.
        """
        customer_segments = context['ti'].xcom_pull(task_ids='load_customer_segment_csv')
        # Placeholder: simulate SMS sending
        print(f"Sending SMS campaign to segments: {list(customer_segments.keys())}")
        return "sms_campaign_results"

    def send_push_notification(**context):
        """
        Send push notification campaign using loaded customer segments.
        """
        customer_segments = context['ti'].xcom_pull(task_ids='load_customer_segment_csv')
        # Placeholder: simulate push notification sending
        print(f"Sending push notifications to segments: {list(customer_segments.keys())}")
        return "push_notification_campaign_results"

    # Define tasks
    load_task = PythonOperator(
        task_id='load_customer_segment_csv',
        python_callable=load_customer_segment_csv,
    )

    email_task = PythonOperator(
        task_id='send_email_campaign',
        python_callable=send_email_campaign,
    )

    sms_task = PythonOperator(
        task_id='send_sms_campaign',
        python_callable=send_sms_campaign,
    )

    push_task = PythonOperator(
        task_id='send_push_notification',
        python_callable=send_push_notification,
    )

    # Set dependencies: fan-out from load task
    load_task >> [email_task, sms_task, push_task]