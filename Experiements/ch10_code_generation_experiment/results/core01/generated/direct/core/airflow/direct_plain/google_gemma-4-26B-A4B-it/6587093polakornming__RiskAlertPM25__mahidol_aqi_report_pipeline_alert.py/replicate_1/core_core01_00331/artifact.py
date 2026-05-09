from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.operators.empty import EmptyOperator
from datetime import datetime, timedelta
import json
import os
import smtplib
from email.mime.text import MIMEText
from email.mime.multipart import MIMEMultipart

def send_aqi_email_alert(**context):
    """
    Reads AQI data and recipient list from local files and sends an email alert.
    """
    data_path = '/opt/airflow/data/tmp_mahidol.json'
    email_list_path = '/opt/airflow/config/pm25_alert_emails.txt'
    config_path = '/opt/airflow/config/config.conf'

    # Parameters provided in description
    location_info = {
        'LATITUDE': '13.794606',
        'LONGITUDE': '100.327256',
        'DESCRIPTION': 'คณะสิ่งแวดล้อมและทรัพยากรศาสตร์ มหาวิทยาลัยมหิดล',
        'COUNTRY': 'Thailand',
        'STATE': 'Nakhon Pathom',
        'CITY': 'Salaya'
    }

    # 1. Load Data
    if not os.path.exists(data_path):
        raise FileNotFoundError(f"AQI data file not found: {data_path}")
    
    with open(data_path, 'r', encoding='utf-8') as f:
        aqi_data = json.load(f)

    # 2. Load Recipients
    if not os.path.exists(email_list_path):
        raise FileNotFoundError(f"Email list file not found: {email_list_path}")
    
    with open(email_list_path, 'r') as f:
        recipients = [line.strip() for line in f if line.strip()]

    if not recipients:
        print("No recipients found in email list. Skipping email.")
        return

    # 3. Prepare Email Content
    subject = f"AQI Alert: Mahidol University ({location_info['CITY']})"
    
    body = f"""
    AQI Alert Notification
    ----------------------
    Location: {location_info['DESCRIPTION']}
    City: {location_info['CITY']}, {location_info['STATE']}, {location_info['COUNTRY']}
    Coordinates: {location_info['LATITUDE']}, {location_info['LONGITUDE']}

    Data Summary:
    {json.dumps(aqi_data, indent=2, ensure_ascii=False)}

    This is an automated alert from the Mahidol AQI Pipeline.
    """

    # 4. Send Email (Using SMTP configuration)
    # Note: In a production environment, credentials should be fetched from Airflow Connections/Variables
    smtp_server = "smtp.gmail.com"
    smtp_port = 587
    sender_email = "alerts@mahidol.ac.th"  # Placeholder
    sender_password = "your_app_password"  # Placeholder

    msg = MIMEMultipart()
    msg['From'] = sender_email
    msg['To'] = ", ".join(recipients)
    msg['Subject'] = subject
    msg.attach(MIMEText(body, 'plain'))

    try:
        # This block is a template. In real Airflow, use EmailOperator or 
        # fetch credentials from Airflow Connections via Hook.
        print(f"Sending email to: {recipients}")
        print(f"Subject: {subject}")
        # smtplib logic would go here if credentials were provided
        # server = smtplib.SMTP(smtp_server, smtp_port)
        # server.starttls()
        # server.login(sender_email, sender_password)
        # server.send_message(msg)
        # server.quit()
        print("Email sent successfully (Simulated).")
    except Exception as e:
        print(f"Failed to send email: {str(e)}")
        raise

default_args = {
    'owner': 'mahidol_aqi',
    'depends_on_past': False,
    'email_on_failure': False,
    'email_on_retry': False,
    'retries': 1,
    'retry_delay': timedelta(minutes=5),
}

with DAG(
    dag_id='mahidol_aqi_pipeline_v2_alert_1',
    default_args=default_args,
    description='Send AQI-based email alerts using Mahidol AQI data',
    schedule_interval=None,
    start_date=datetime(2025, 3, 20),
    catchup=False,
    tags=['environmental_monitoring', 'alerting'],
) as dag:

    start_node = EmptyOperator(
        task_id='start_pipeline'
    )

    alert_email_task = PythonOperator(
        task_id='alert_email',
        python_callable=send_aqi_email_alert,
        provide_context=True
    )

    end_node = EmptyOperator(
        task_id='end_pipeline'
    )

    start_node >> alert_email_task >> end_node