import pendulum
from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.utils.dates import days_ago

default_args = {
    'owner': 'airflow',
    'depends_on_past': False,
    'start_date': pendulum.datetime(2024, 1, 1, tz="UTC"),
    'retries': 2,
    'retry_delay': pendulum.duration(minutes=5),
    'email_on_failure': False,
    'email_on_retry': False,
}

def load_customer_segment_csv():
    """
    Load customer segment data from CSV.
    In a real scenario, this would read from a file path.
    """
    # Simulate loading data; replace with actual CSV reading logic.
    import pandas as pd
    # Example: df = pd.read_csv('/path/to/customer_segment.csv')
    df = pd.DataFrame({'customer_id': [1, 2, 3], 'segment': ['A', 'B', 'C']})
    print(f"Loaded customer segments: {df.shape[0]} rows")
    return df.to_dict('records')

def send_email_campaign(**context):
    """
    Send email campaign using the loaded customer segments.
    """
    customer_segments = context['ti'].xcom_pull(task_ids='load_customer_segment_csv')
    print(f"Sending email campaign to {len(customer_segments)} segments")
    # Simulate email sending logic.
    # In production, integrate with an email service (e.g., SMTP, SendGrid).
    return {'status': 'success', 'campaign': 'email', 'recipients': len(customer_segments)}

def send_sms_campaign(**context):
    """
    Send SMS campaign using the loaded customer segments.
    """
    customer_segments = context['ti'].xcom_pull(task_ids='load_customer_segment_csv')
    print(f"Sending SMS campaign to {len(customer_segments)} segments")
    # Simulate SMS API call.
    # In production, use requests to call an SMS provider API.
    return {'status': 'success', 'campaign': 'sms', 'recipients': len(customer_segments)}

def send_push_notification(**context):
    """
    Send push notification campaign using the loaded customer segments.
    """
    customer_segments = context['ti'].xcom_pull(task_ids='load_customer_segment_csv')
    print(f"Sending push notification campaign to {len(customer_segments)} segments")
    # Simulate push notification API call.
    # In production, use requests to call a push service (e.g., Firebase).
    return {'status': 'success', 'campaign': 'push', 'recipients': len(customer_segments)}

with DAG(
    dag_id='multi_channel_marketing_campaign',
    default_args=default_args,
    description='Load customer segments and trigger parallel email, SMS, and push campaigns.',
    schedule_interval='@daily',
    catchup=False,
    tags=['marketing', 'fan_out'],
) as dag:

    load_customer_segment_csv_task = PythonOperator(
        task_id='load_customer_segment_csv',
        python_callable=load_customer_segment_csv,
        retries=2,
        retry_delay=pendulum.duration(minutes=5),
    )

    send_email_campaign_task = PythonOperator(
        task_id='send_email_campaign',
        python_callable=send_email_campaign,
        retries=2,
        retry_delay=pendulum.duration(minutes=5),
    )

    send_sms_campaign_task = PythonOperator(
        task_id='send_sms_campaign',
        python_callable=send_sms_campaign,
        retries=2,
        retry_delay=pendulum.duration(minutes=5),
    )

    send_push_notification_task = PythonOperator(
        task_id='send_push_notification',
        python_callable=send_push_notification,
        retries=2,
        retry_delay=pendulum.duration(minutes=5),
    )

    # Define dependencies: fan-out from load task to all three campaign tasks.
    load_customer_segment_csv_task >> [send_email_campaign_task, send_sms_campaign_task, send_push_notification_task]