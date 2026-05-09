from airflow import DAG
from airflow.operators.python import PythonOperator
from datetime import datetime
import configparser
import json
import smtplib
from email.mime.text import MIMEText
import logging

# Default arguments for the DAG
default_args = {
    'owner': 'airflow',
    'depends_on_past': False,
    'email_on_failure': False,
    'email_on_retry': False,
    'retries': 1,
}

def send_aqi_alert():
    """
    Sends an email alert if PM2.5 levels exceed the configured threshold.
    Reads configuration and data from local files.
    """
    # File paths
    config_path = '/opt/airflow/config/config.conf'
    alert_emails_path = '/opt/airflow/config/pm25_alert_emails.txt'
    aqi_data_path = '/opt/airflow/data/tmp_mahidol.json'
    
    # Location metadata
    latitude = '13.794606'
    longitude = '100.327256'
    description = 'คณะสิ่งแวดล้อมและทรัพยากรศาสตร์ มหาวิทยาลัยมหิดล'
    country = 'Thailand'
    state = 'Nakhon Pathom'
    city = 'Salaya'
    
    # Load configuration
    config = configparser.ConfigParser()
    try:
        config.read(config_path)
    except Exception as e:
        logging.error(f"Failed to read config file {config_path}: {e}")
        raise
    
    # SMTP configuration
    smtp_host = config.get('smtp', 'host', fallback='smtp.gmail.com')
    smtp_port = config.getint('smtp', 'port', fallback=587)
    smtp_username = config.get('smtp', 'username', fallback=None)
    smtp_password = config.get('smtp', 'password', fallback=None)
    use_tls = config.getboolean('smtp', 'use_tls', fallback=True)
    sender_email = config.get('alert', 'sender', fallback=smtp_username)
    
    # Alert threshold
    threshold = config.getint('alert', 'threshold', fallback=50)
    
    # Load recipient email list
    try:
        with open(alert_emails_path, 'r') as f:
            recipients = [line.strip() for line in f if line.strip() and not line.startswith('#')]
    except Exception as e:
        logging.error(f"Failed to read alert emails file {alert_emails_path}: {e}")
        raise
    
    if not recipients:
        logging.warning("No recipient email addresses found. Alert will not be sent.")
        return
    
    # Load AQI data
    try:
        with open(aqi_data_path, 'r') as f:
            aqi_data = json.load(f)
    except Exception as e:
        logging.error(f"Failed to read AQI data file {aqi_data_path}: {e}")
        raise
    
    # Determine maximum PM2.5 value
    try:
        if isinstance(aqi_data, list):
            # Extract pm25 values, default to 0 if missing
            pm25_values = [record.get('pm25', 0) for record in aqi_data]
            max_pm25 = max(pm25_values) if pm25_values else 0
        elif isinstance(aqi_data, dict):
            max_pm25 = aqi_data.get('pm25', 0)
        else:
            logging.error(f"Unexpected AQI data format: {type(aqi_data)}")
            max_pm25 = 0
    except Exception as e:
        logging.error(f"Error processing AQI data: {e}")
        raise
    
    # Check if alert is needed
    if max_pm25 <= threshold:
        logging.info(f"PM2.5 level {max_pm25} is at or below threshold {threshold}. No alert needed.")
        return
    
    # Compose email message
    subject = f"AQI Alert - Mahidol University (PM2.5: {max_pm25} µg/m³)"
    body = f"""
    <html>
    <body>
        <h2>AQI Alert for Mahidol University</h2>
        <p><strong>Location:</strong> {description}<br>
        Latitude: {latitude}, Longitude: {longitude}<br>
        {city}, {state}, {country}</p>
        <p><strong>Current PM2.5 Level:</strong> {max_pm25} µg/m³</p>
        <p><strong>Alert Threshold:</strong> {threshold} µg/m³</p>
        <p>This alert is generated automatically by the Mahidol AQI monitoring pipeline.</p>
    </body>
    </html>
    """
    
    msg = MIMEText(body, 'html')
    msg['Subject'] = subject
    msg['From'] = sender_email or smtp_username
    msg['To'] = ', '.join(recipients)
    
    # Send email via SMTP
    try:
        with smtplib.SMTP(smtp_host, smtp_port) as server:
            if use_tls:
                server.starttls()
            if smtp_username and smtp_password:
                server.login(smtp_username, smtp_password)
            server.sendmail(msg['From'], recipients, msg.as_string())
        logging.info(f"AQI alert email successfully sent to {len(recipients)} recipient(s).")
    except Exception as e:
        logging.error(f"Failed to send email alert: {e}")
        raise

# Define the DAG
with DAG(
    dag_id='mahidol_aqi_pipeline_v2_alert_1',
    default_args=default_args,
    description='Send AQI-based email alerts using Mahidol AQI data',
    schedule_interval=None,  # Manual trigger
    start_date=datetime(2025, 3, 20),
    catchup=False,
    tags=['environmental_monitoring', 'alert'],
) as dag:
    alert_email_task = PythonOperator(
        task_id='alert_email',
        python_callable=send_aqi_alert,
    )