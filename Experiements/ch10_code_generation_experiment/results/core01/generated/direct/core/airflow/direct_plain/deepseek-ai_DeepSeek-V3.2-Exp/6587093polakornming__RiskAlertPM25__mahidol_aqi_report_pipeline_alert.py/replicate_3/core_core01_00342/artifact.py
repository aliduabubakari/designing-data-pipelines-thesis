import json
import smtplib
import logging
from email.mime.text import MIMEText
from email.mime.multipart import MIMEMultipart
from datetime import datetime, timedelta
from pathlib import Path

from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.utils.dates import days_ago

default_args = {
    'owner': 'airflow',
    'depends_on_past': False,
    'email_on_failure': False,
    'email_on_retry': False,
    'retries': 1,
    'retry_delay': timedelta(minutes=5),
}

def send_aqi_email_alert(**kwargs):
    """
    Send email alerts based on AQI values in the prepared Mahidol dataset.
    """
    # Parameters from pipeline description
    latitude = kwargs.get('latitude', 13.794606)
    longitude = kwargs.get('longitude', 100.327256)
    description = kwargs.get('description', 'คณะสิ่งแวดล้อมและทรัพยากรศาสตร์ มหาวิทยาลัยมหิดล')
    country = kwargs.get('country', 'Thailand')
    state = kwargs.get('state', 'Nakhon Pathom')
    city = kwargs.get('city', 'Salaya')
    
    # File paths from pipeline description
    data_file = Path('/opt/airflow/data/tmp_mahidol.json')
    emails_file = Path('/opt/airflow/config/pm25_alert_emails.txt')
    config_file = Path('/opt/airflow/config/config.conf')
    
    # Read AQI data
    if not data_file.exists():
        raise FileNotFoundError(f"AQI data file not found: {data_file}")
    
    with open(data_file, 'r') as f:
        aqi_data = json.load(f)
    
    # Read recipient emails
    if not emails_file.exists():
        raise FileNotFoundError(f"Email list file not found: {emails_file}")
    
    with open(emails_file, 'r') as f:
        recipient_emails = [line.strip() for line in f if line.strip()]
    
    # Read configuration
    config = {}
    if config_file.exists():
        with open(config_file, 'r') as f:
            for line in f:
                line = line.strip()
                if line and '=' in line:
                    key, value = line.split('=', 1)
                    config[key.strip()] = value.strip()
    
    # Extract AQI value (assuming structure)
    aqi_value = None
    if isinstance(aqi_data, dict):
        aqi_value = aqi_data.get('aqi') or aqi_data.get('AQI') or aqi_data.get('pm25')
    elif isinstance(aqi_data, list) and len(aqi_data) > 0:
        aqi_value = aqi_data[0].get('aqi') if isinstance(aqi_data[0], dict) else None
    
    # Determine alert level
    alert_level = "UNKNOWN"
    if aqi_value is not None:
        if aqi_value <= 50:
            alert_level = "GOOD"
        elif aqi_value <= 100:
            alert_level = "MODERATE"
        elif aqi_value <= 150:
            alert_level = "UNHEALTHY FOR SENSITIVE GROUPS"
        elif aqi_value <= 200:
            alert_level = "UNHEALTHY"
        elif aqi_value <= 300:
            alert_level = "VERY UNHEALTHY"
        else:
            alert_level = "HAZARDOUS"
    
    # Create email content
    subject = f"AQI Alert: {alert_level} - {description}"
    
    body = f"""
    AQI Alert Notification
    
    Location: {description}
    Coordinates: {latitude}, {longitude}
    {city}, {state}, {country}
    
    Current AQI Value: {aqi_value if aqi_value is not None else 'N/A'}
    Alert Level: {alert_level}
    
    Timestamp: {datetime.now().strftime('%Y-%m-%d %H:%M:%S')}
    
    This is an automated alert from the Mahidol AQI Monitoring System.
    """
    
    # Send emails
    smtp_server = config.get('smtp_server', 'smtp.gmail.com')
    smtp_port = int(config.get('smtp_port', 587))
    sender_email = config.get('sender_email', 'alerts@example.com')
    sender_password = config.get('sender_password', '')
    
    if not sender_password:
        logging.warning("No email password configured in config.conf")
        return f"Alert prepared but not sent (no credentials). AQI: {aqi_value}, Level: {alert_level}"
    
    sent_count = 0
    for recipient in recipient_emails:
        try:
            msg = MIMEMultipart()
            msg['From'] = sender_email
            msg['To'] = recipient
            msg['Subject'] = subject
            
            msg.attach(MIMEText(body, 'plain'))
            
            with smtplib.SMTP(smtp_server, smtp_port) as server:
                server.starttls()
                server.login(sender_email, sender_password)
                server.send_message(msg)
            
            sent_count += 1
            logging.info(f"Alert email sent to {recipient}")
        except Exception as e:
            logging.error(f"Failed to send email to {recipient}: {str(e)}")
    
    return f"Sent {sent_count}/{len(recipient_emails)} alert emails. AQI: {aqi_value}, Level: {alert_level}"

with DAG(
    dag_id='mahidol_aqi_pipeline_v2_alert_1',
    default_args=default_args,
    description='Send AQI-based email alerts using Mahidol AQI data',
    schedule_interval=None,
    start_date=datetime(2025, 3, 20),
    catchup=False,
    tags=['environmental_monitoring', 'aqi', 'alert'],
) as dag:
    
    alert_email_task = PythonOperator(
        task_id='alert_email',
        python_callable=send_aqi_email_alert,
        op_kwargs={
            'latitude': 13.794606,
            'longitude': 100.327256,
            'description': 'คณะสิ่งแวดล้อมและทรัพยากรศาสตร์ มหาวิทยาลัยมหิดล',
            'country': 'Thailand',
            'state': 'Nakhon Pathom',
            'city': 'Salaya',
        },
        provide_context=True,
    )
    
    alert_email_task