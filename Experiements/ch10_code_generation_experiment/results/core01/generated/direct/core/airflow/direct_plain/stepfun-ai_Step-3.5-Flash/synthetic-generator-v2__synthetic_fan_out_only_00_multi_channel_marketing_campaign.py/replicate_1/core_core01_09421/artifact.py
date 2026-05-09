from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.utils.dates import days_ago
from datetime import timedelta
import pandas as pd
import logging
import os

# Default arguments for DAG
default_args = {
    'retries': 2,
    'retry_delay': timedelta(minutes=5),
    'email_on_failure': False,
    'email_on_retry': False,
}

# DAG definition
with DAG(
    dag_id='multi_channel_marketing_campaign',
    description='Multi-Channel Marketing Campaign - Fan-out pattern',
    schedule_interval='@daily',
    start_date=days_ago(1, hour=0),  # Runs daily starting yesterday
    catchup=False,
    default_args=default_args,
    tags=['marketing', 'fan-out', 'campaign'],
    max_active_runs=1,
    doc_md="""
    ## Multi-Channel Marketing Campaign
    Loads customer segment data and triggers parallel email, SMS, and push campaigns.
    Pattern: Fan-out only (no reconvergence).
    """
) as dag:

    def load_customer_segment_csv(**context):
        """
        Load customer segment data from CSV file.
        Returns data as list of dictionaries for XCom passing.
        """
        # Get file path from Airflow Variable or use default
        file_path = os.getenv('CUSTOMER_SEGMENT_CSV_PATH', '/opt/airflow/data/customer_segments.csv')
        
        logging.info(f"Loading customer segment data from: {file_path}")
        
        try:
            # Read CSV file
            df = pd.read_csv(file_path)
            logging.info(f"Loaded {len(df)} customer records")
            
            # Convert to list of dictionaries for XCom
            # Note: For large datasets, consider passing file path instead of data
            customer_segments = df.to_dict('records')
            
            # Log sample
            if customer_segments:
                logging.info(f"Sample record: {customer_segments[0]}")
            
            return customer_segments
            
        except FileNotFoundError:
            logging.error(f"CSV file not found: {file_path}")
            raise
        except Exception as e:
            logging.error(f"Error loading CSV: {str(e)}")
            raise

    def send_email_campaign(**context):
        """
        Send email campaign to customer segments.
        Pulls customer_segments from XCom.
        """
        ti = context['ti']
        customer_segments = ti.xcom_pull(task_ids='load_customer_segment_csv')
        
        if not customer_segments:
            logging.warning("No customer segments received for email campaign")
            return
        
        logging.info(f"Starting email campaign for {len(customer_segments)} customers")
        
        # Simulate email campaign execution
        # In production, integrate with email service API (e.g., SendGrid, AWS SES)
        successful = 0
        failed = 0
        
        for segment in customer_segments:
            try:
                # Extract email and other fields
                email = segment.get('email')
                if email:
                    # Simulate API call to email service
                    # response = email_service.send(
                    #     to=email,
                    #     template_id=segment.get('template_id'),
                    #     data=segment
                    # )
                    successful += 1
                else:
                    logging.warning(f"Missing email for segment: {segment.get('customer_id')}")
                    failed += 1
            except Exception as e:
                logging.error(f"Failed to send email to {segment.get('email')}: {str(e)}")
                failed += 1
        
        logging.info(f"Email campaign completed: {successful} sent, {failed} failed")
        
        # Return results for XCom
        return {
            'channel': 'email',
            'total': len(customer_segments),
            'successful': successful,
            'failed': failed
        }

    def send_sms_campaign(**context):
        """
        Send SMS campaign to customer segments via HTTP API.
        Pulls customer_segments from XCom.
        """
        ti = context['ti']
        customer_segments = ti.xcom_pull(task_ids='load_customer_segment_csv')
        
        if not customer_segments:
            logging.warning("No customer segments received for SMS campaign")
            return
        
        logging.info(f"Starting SMS campaign for {len(customer_segments)} customers")
        
        # Simulate SMS campaign execution
        # In production, use requests.post() to SMS provider API
        successful = 0
        failed = 0
        
        for segment in customer_segments:
            try:
                phone = segment.get('phone')
                if phone:
                    # Simulate HTTP request to SMS service
                    # response = requests.post(
                    #     url=os.getenv('SMS_API_URL'),
                    #     json={'phone': phone, 'message': segment.get('message')},
                    #     headers={'Authorization': f"Bearer {os.getenv('SMS_API_KEY')}"}
                    # )
                    successful += 1
                else:
                    logging.warning(f"Missing phone for segment: {segment.get('customer_id')}")
                    failed += 1
            except Exception as e:
                logging.error(f"Failed to send SMS to {segment.get('phone')}: {str(e)}")
                failed += 1
        
        logging.info(f"SMS campaign completed: {successful} sent, {failed} failed")
        
        return {
            'channel': 'sms',
            'total': len(customer_segments),
            'successful': successful,
            'failed': failed
        }

    def send_push_notification(**context):
        """
        Send push notification campaign to customer segments via HTTP API.
        Pulls customer_segments from XCom.
        """
        ti = context['ti']
        customer_segments = ti.xcom_pull(task_ids='load_customer_segment_csv')
        
        if not customer_segments:
            logging.warning("No customer segments received for push campaign")
            return
        
        logging.info(f"Starting push notification campaign for {len(customer_segments)} customers")
        
        # Simulate push notification execution
        # In production, use requests.post() to push service API
        successful = 0
        failed = 0
        
        for segment in customer_segments:
            try:
                device_token = segment.get('device_token')
                if device_token:
                    # Simulate HTTP request to push service
                    # response = requests.post(
                    #     url=os.getenv('PUSH_API_URL'),
                    #     json={'token': device_token, 'payload': segment.get('payload')},
                    #     headers={'Authorization': f"Bearer {os.getenv('PUSH_API_KEY')}"}
                    # )
                    successful += 1
                else:
                    logging.warning(f"Missing device_token for segment: {segment.get('customer_id')}")
                    failed += 1
            except Exception as e:
                logging.error(f"Failed to send push to {segment.get('device_token')}: {str(e)}")
                failed += 1
        
        logging.info(f"Push campaign completed: {successful} sent, {failed} failed")
        
        return {
            'channel': 'push',
            'total': len(customer_segments),
            'successful': successful,
            'failed': failed
        }

    # Define tasks
    load_task = PythonOperator(
        task_id='load_customer_segment_csv',
        python_callable=load_customer_segment_csv,
        provide_context=True,
        doc_md="""
        **Objective:** Load customer segment data from CSV file.
        **Mechanism:** Python callable reading CSV.
        **Input:** `customer_segment_csv` (file path from env var or default).
        **Output:** `customer_segments` (list of dicts via XCom).
        **Retries:** 2 with 5-minute delay.
        """
    )

    email_task = PythonOperator(
        task_id='send_email_campaign',
        python_callable=send_email_campaign,
        provide_context=True,
        doc_md="""
        **Objective:** Send email campaign to customer segments.
        **Mechanism:** Python callable (simulates email service integration).
        **Input:** `customer_segments` (from XCom).
        **Output:** `email_campaign_results` (dict via XCom).
        **Retries:** 2 with 5-minute delay.
        """
    )

    sms_task = PythonOperator(
        task_id='send_sms_campaign',
        python_callable=send_sms_campaign,
        provide_context=True,
        doc_md="""
        **Objective:** Send SMS campaign via HTTP API.
        **Mechanism:** Python callable (simulates HTTP requests to SMS API).
        **Input:** `customer_segments` (from XCom).
        **Output:** `sms_campaign_results` (dict via XCom).
        **Retries:** 2 with 5-minute delay.
        """
    )

    push_task = PythonOperator(
        task_id='send_push_notification',
        python_callable=send_push_notification,
        provide_context=True,
        doc_md="""
        **Objective:** Send push notifications via HTTP API.
        **Mechanism:** Python callable (simulates HTTP requests to push API).
        **Input:** `customer_segments` (from XCom).
        **Output:** `push_notification_campaign_results` (dict via XCom).
        **Retries:** 2 with 5-minute delay.
        """
    )

    # Set dependencies: Fan-out pattern
    load_task >> [email_task, sms_task, push_task]