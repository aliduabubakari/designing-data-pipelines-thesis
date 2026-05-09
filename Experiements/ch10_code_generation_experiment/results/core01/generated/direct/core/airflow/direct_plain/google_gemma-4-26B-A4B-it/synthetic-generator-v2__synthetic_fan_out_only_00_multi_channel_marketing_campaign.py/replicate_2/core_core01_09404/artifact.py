from datetime import datetime, timedelta
from airflow import DAG
from airflow.operators.python import PythonOperator

# Default arguments based on pipeline description
default_args = {
    'owner': 'marketing',
    'depends_on_past': False,
    'start_date': datetime(2024, 1, 1),
    'email_on_failure': False,
    'email_on_retry': False,
    'retries': 2,
    'retry_delay': timedelta(minutes=5),
}

def load_customer_segment_csv_func(**kwargs):
    """
    Objective: Load customer segment data from CSV.
    Mechanism: python_callable
    """
    print("Loading customer segment data from filesystem...")
    # In a real scenario, this would read a file and return data or push to XCom
    customer_segments = {"segment_id": "premium_users", "count": 1500}
    return customer_segments

def send_email_campaign_func(**kwargs):
    """
    Objective: Send the email campaign to the selected segment.
    Mechanism: python_callable (Email service integration)
    """
    ti = kwargs['ti']
    customer_segments = ti.xcom_pull(task_ids='load_customer_segment_csv')
    print(f"Sending email campaign to segment: {customer_segments}")
    return "email_campaign_results_success"

def send_sms_campaign_func(**kwargs):
    """
    Objective: Send the SMS campaign to the selected segment.
    Mechanism: python_callable (SMS API integration)
    """
    ti = kwargs['ti']
    customer_segments = ti.xcom_pull(task_ids='load_customer_segment_csv')
    print(f"Sending SMS campaign to segment: {customer_segments}")
    return "sms_campaign_results_success"

def send_push_notification_func(**kwargs):
    """
    Objective: Send the push-notification campaign to the selected segment.
    Mechanism: python_callable (Push-notification API integration)
    """
    ti = kwargs['ti']
    customer_segments = ti.xcom_pull(task_ids='load_customer_segment_csv')
    print(f"Sending push notification campaign to segment: {customer_segments}")
    return "push_notification_campaign_results_success"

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
    # load_customer_segment_csv -> [send_email_campaign, send_sms_campaign, send_push_notification]
    load_customer_segment_csv >> [
        send_email_campaign,
        send_sms_campaign,
        send_push_notification
    ]