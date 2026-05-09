from datetime import datetime, timedelta
from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.models import Variable

default_args = {
    'retries': 2,
    'retry_delay': timedelta(minutes=5),
    'start_date': datetime(2024, 1, 1),
}

def load_customer_segment_csv(**context):
    """
    Load customer segment data from CSV file.
    Uses Airflow Variable to get the file path.
    Returns customer segments data via XCom.
    """
    file_path = Variable.get("customer_segment_csv", default_var="/opt/airflow/data/customer_segment.csv")
    
    # Simulate CSV loading - in production, use pandas or csv module
    # For this example, return mock data structure
    customer_segments = [
        {"customer_id": 1, "email": "user1@example.com", "phone": "+1234567890", "push_token": "token_1"},
        {"customer_id": 2, "email": "user2@example.com", "phone": "+1234567891", "push_token": "token_2"},
    ]
    
    # Log for debugging
    print(f"Loaded {len(customer_segments)} customer segments from {file_path}")
    return customer_segments

def send_email_campaign(**context):
    """
    Send email campaign to customer segments.
    Pulls customer_segments from XCom.
    Simulates email service integration.
    """
    ti = context['ti']
    customer_segments = ti.xcom_pull(task_ids='load_customer_segment_csv')
    
    if not customer_segments:
        raise ValueError("No customer segments received for email campaign")
    
    # Simulate email sending - in production, integrate with email service API
    email_count = len(customer_segments)
    print(f"Sending email campaign to {email_count} customers")
    
    # Return mock results
    results = {
        "campaign_type": "email",
        "recipients_count": email_count,
        "status": "sent",
        "timestamp": datetime.now().isoformat()
    }
    return results

def send_sms_campaign(**context):
    """
    Send SMS campaign to customer segments.
    Pulls customer_segments from XCom.
    Simulates SMS API integration.
    """
    ti = context['ti']
    customer_segments = ti.xcom_pull(task_ids='load_customer_segment_csv')
    
    if not customer_segments:
        raise ValueError("No customer segments received for SMS campaign")
    
    # Simulate SMS sending - in production, make HTTP request to SMS API
    sms_count = len(customer_segments)
    print(f"Sending SMS campaign to {sms_count} customers")
    
    results = {
        "campaign_type": "sms",
        "recipients_count": sms_count,
        "status": "sent",
        "timestamp": datetime.now().isoformat()
    }
    return results

def send_push_notification(**context):
    """
    Send push notification campaign to customer segments.
    Pulls customer_segments from XCom.
    Simulates push-notification API integration.
    """
    ti = context['ti']
    customer_segments = ti.xcom_pull(task_ids='load_customer_segment_csv')
    
    if not customer_segments:
        raise ValueError("No customer segments received for push notification campaign")
    
    # Simulate push notification - in production, make HTTP request to push API
    push_count = len(customer_segments)
    print(f"Sending push notifications to {push_count} customers")
    
    results = {
        "campaign_type": "push",
        "recipients_count": push_count,
        "status": "sent",
        "timestamp": datetime.now().isoformat()
    }
    return results

with DAG(
    'synthetic-generator-v2__synthetic_fan_out_only_00_multi_channel_marketing_campaign',
    schedule_interval='@daily',
    catchup=False,
    default_args=default_args,
    tags=['marketing', 'fan_out', 'multi_channel'],
    doc_md="""
    ## Multi-Channel Marketing Campaign DAG
    
    Loads customer segment data and triggers parallel email, SMS, and push-notification campaigns.
    
    **Pattern**: Fan-out only (no reconvergence)
    
    **External Systems**:
    - Filesystem: Customer segment CSV source
    - Email: Email campaign delivery service
    - HTTP API: SMS delivery service
    - HTTP API: Push-notification delivery service
    """
) as dag:

    load_customer_segment_csv = PythonOperator(
        task_id='load_customer_segment_csv',
        python_callable=load_customer_segment_csv,
        provide_context=True,
    )

    send_email_campaign = PythonOperator(
        task_id='send_email_campaign',
        python_callable=send_email_campaign,
        provide_context=True,
    )

    send_sms_campaign = PythonOperator(
        task_id='send_sms_campaign',
        python_callable=send_sms_campaign,
        provide_context=True,
    )

    send_push_notification = PythonOperator(
        task_id='send_push_notification',
        python_callable=send_push_notification,
        provide_context=True,
    )

    # Define dependencies: load triggers all three campaigns in parallel
    load_customer_segment_csv >> [send_email_campaign, send_sms_campaign, send_push_notification]