from datetime import datetime, timedelta
from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.models.taskinstance import TaskInstance
from airflow.utils.context import Context

default_args = {
    'owner': 'airflow',
    'depends_on_past': False,
    'start_date': datetime(2024, 1, 1),
    'retries': 2,
    'retry_delay': timedelta(minutes=5),
}

with DAG(
    dag_id='multi_channel_marketing_campaign',
    default_args=default_args,
    schedule_interval='@daily',
    catchup=False,
    tags=['marketing', 'campaign'],
    description='Load customer-segment data and trigger parallel email, SMS, and push-notification campaigns',
) as dag:
    
    def load_customer_segment_csv(**context):
        """Load customer segment data from CSV file."""
        # In a real implementation, this would read from a file system
        # For now, we'll simulate loading customer segments
        customer_segments = {
            'segment_id': 'premium_customers',
            'customers': [
                {'id': 1, 'email': 'customer1@example.com', 'phone': '+1234567890', 'device_token': 'token1'},
                {'id': 2, 'email': 'customer2@example.com', 'phone': '+1234567891', 'device_token': 'token2'},
                {'id': 3, 'email': 'customer3@example.com', 'phone': '+1234567892', 'device_token': 'token3'},
            ]
        }
        
        # Push to XCom for downstream tasks
        task_instance: TaskInstance = context['task_instance']
        task_instance.xcom_push(key='customer_segments', value=customer_segments)
        
        print(f"Loaded {len(customer_segments['customers'])} customer segments")
        return customer_segments
    
    def send_email_campaign(**context):
        """Send email campaign to customer segments."""
        task_instance: TaskInstance = context['task_instance']
        customer_segments = task_instance.xcom_pull(
            task_ids='load_customer_segment_csv',
            key='customer_segments'
        )
        
        if not customer_segments:
            raise ValueError("No customer segments found")
        
        # Simulate sending email campaign
        email_results = {
            'campaign_id': f'email_{datetime.now().strftime("%Y%m%d_%H%M%S")}',
            'segment_id': customer_segments['segment_id'],
            'sent_count': 0,
            'failed_count': 0,
            'results': []
        }
        
        for customer in customer_segments['customers']:
            # In real implementation, this would call email service API
            result = {
                'customer_id': customer['id'],
                'email': customer['email'],
                'status': 'sent',
                'timestamp': datetime.now().isoformat()
            }
            email_results['results'].append(result)
            email_results['sent_count'] += 1
            print(f"Sent email to {customer['email']}")
        
        # Push results to XCom
        task_instance.xcom_push(key='email_campaign_results', value=email_results)
        print(f"Email campaign completed: {email_results['sent_count']} emails sent")
        return email_results
    
    def send_sms_campaign(**context):
        """Send SMS campaign to customer segments."""
        task_instance: TaskInstance = context['task_instance']
        customer_segments = task_instance.xcom_pull(
            task_ids='load_customer_segment_csv',
            key='customer_segments'
        )
        
        if not customer_segments:
            raise ValueError("No customer segments found")
        
        # Simulate sending SMS campaign
        sms_results = {
            'campaign_id': f'sms_{datetime.now().strftime("%Y%m%d_%H%M%S")}',
            'segment_id': customer_segments['segment_id'],
            'sent_count': 0,
            'failed_count': 0,
            'results': []
        }
        
        for customer in customer_segments['customers']:
            # In real implementation, this would call SMS API
            result = {
                'customer_id': customer['id'],
                'phone': customer['phone'],
                'status': 'sent',
                'timestamp': datetime.now().isoformat()
            }
            sms_results['results'].append(result)
            sms_results['sent_count'] += 1
            print(f"Sent SMS to {customer['phone']}")
        
        # Push results to XCom
        task_instance.xcom_push(key='sms_campaign_results', value=sms_results)
        print(f"SMS campaign completed: {sms_results['sent_count']} SMS sent")
        return sms_results
    
    def send_push_notification(**context):
        """Send push notification campaign to customer segments."""
        task_instance: TaskInstance = context['task_instance']
        customer_segments = task_instance.xcom_pull(
            task_ids='load_customer_segment_csv',
            key='customer_segments'
        )
        
        if not customer_segments:
            raise ValueError("No customer segments found")
        
        # Simulate sending push notification campaign
        push_results = {
            'campaign_id': f'push_{datetime.now().strftime("%Y%m%d_%H%M%S")}',
            'segment_id': customer_segments['segment_id'],
            'sent_count': 0,
            'failed_count': 0,
            'results': []
        }
        
        for customer in customer_segments['customers']:
            # In real implementation, this would call push notification API
            result = {
                'customer_id': customer['id'],
                'device_token': customer['device_token'],
                'status': 'sent',
                'timestamp': datetime.now().isoformat()
            }
            push_results['results'].append(result)
            push_results['sent_count'] += 1
            print(f"Sent push notification to device {customer['device_token']}")
        
        # Push results to XCom
        task_instance.xcom_push(key='push_notification_campaign_results', value=push_results)
        print(f"Push notification campaign completed: {push_results['sent_count']} notifications sent")
        return push_results
    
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
    
    # Set up dependencies (fan-out pattern)
    load_task >> [email_task, sms_task, push_task]