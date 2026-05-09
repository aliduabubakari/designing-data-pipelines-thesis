from airflow import DAG
from airflow.operators.python import PythonOperator
from datetime import datetime
import json
import smtplib
from email.mime.text import MIMEText
from email.mime.multipart import MIMEMultipart

def send_aqi_email_alert():
    # Read AQI data
    with open('/opt/airflow/data/tmp_mahidol.json', 'r') as f:
        aqi_data = json.load(f)
    
    # Read email recipients
    with open('/opt/airflow/config/pm25_alert_emails.txt', 'r') as f:
        recipients = [line.strip() for line in f.readlines() if line.strip()]
    
    # Read configuration
    with open('/opt/airflow/config/config.conf', 'r') as f:
        config = {}
        for line in f:
            if '=' in line:
                key, value = line.strip().split('=', 1)
                config[key] = value
    
    # Extract AQI value (assuming structure based on typical AQI data)
    aqi_value = aqi_data.get('aqi', 0)
    
    # Email configuration (using Gmail SMTP as specified)
    smtp_server = 'smtp.gmail.com'
    smtp_port = 587
    email_user = config.get('email_user', '')
    email_password = config.get('email_password', '')
    
    # Location parameters
    latitude = '13.794606'
    longitude = '100.327256'
    description = 'คณะสิ่งแวดล้อมและทรัพยากรศาสตร์ มหาวิทยาลัยมหิดล'
    country = 'Thailand'
    state = 'Nakhon Pathom'
    city = 'Salaya'
    
    # Create email content
    subject = f"AQI Alert: {aqi_value} at Mahidol University"
    body = f"""
    AQI Alert Notification
    
    Location: {description}
    Coordinates: {latitude}, {longitude}
    {city}, {state}, {country}
    
    Current AQI Value: {aqi_value}
    
    Please take appropriate precautions based on the air quality index.
    """
    
    # Send email to each recipient
    for recipient in recipients:
        try:
            msg = MIMEMultipart()
            msg['From'] = email_user
            msg['To'] = recipient
            msg['Subject'] = subject
            
            msg.attach(MIMEText(body, 'plain'))
            
            server = smtplib.SMTP(smtp_server, smtp_port)
            server.starttls()
            server.login(email_user, email_password)
            server.send_message(msg)
            server.quit()
            
            print(f"Email sent successfully to {recipient}")
        except Exception as e:
            print(f"Failed to send email to {recipient}: {str(e)}")
            raise

default_args = {
    'owner': 'airflow',
    'start_date': datetime(2025, 3, 20),
    'retries': 1,
}

with DAG(
    'mahidol_aqi_pipeline_v2_alert_1',
    default_args=default_args,
    schedule_interval=None,
    catchup=False,
    tags=['environmental_monitoring'],
) as dag:
    
    alert_email_task = PythonOperator(
        task_id='alert_email',
        python_callable=send_aqi_email_alert,
    )