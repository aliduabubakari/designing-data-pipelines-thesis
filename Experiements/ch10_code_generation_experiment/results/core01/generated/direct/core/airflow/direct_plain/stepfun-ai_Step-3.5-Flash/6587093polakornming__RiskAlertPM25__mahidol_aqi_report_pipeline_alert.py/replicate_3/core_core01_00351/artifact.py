"""
DAG for Mahidol AQI Alert Pipeline.
Sends email alerts based on AQI values from prepared data.
"""

from datetime import datetime
import json
import configparser
import smtplib
from email.mime.text import MIMEText
import logging

from airflow import DAG
from airflow.operators.python import PythonOperator

# Default arguments for the DAG
default_args = {
    'owner': 'airflow',
    'depends_on_past': False,
    'start_date': datetime(2025, 3, 20),
    'email_on_failure': False,
    'email_on_retry': False,
    'retries': 1,
}

def send_alert_email(LATITUDE, LONGITUDE, DESCRIPTION, COUNTRY, STATE, CITY, **kwargs):
    """
    Sends an email alert if AQI exceeds threshold.
    Reads data from files and configuration.
    """
    logger = logging.getLogger(__name__)
    
    # File paths
    data_file = '/opt/airflow/data/tmp_mahidol.json'
    email_list_file = '/opt/airflow/config/pm25_alert_emails.txt'
    config_file = '/opt/airflow/config/config.conf'
    
    # Read email list
    try:
        with open(email_list_file, 'r') as f:
            emails = [line.strip() for line in f if line.strip()]
        if not emails:
            logger.warning("No email addresses found in %s", email_list_file)
            return
    except FileNotFoundError:
        logger.error("Email list file not found: %s", email_list_file)
        raise
    
    # Read configuration
    config = configparser.ConfigParser()
    try:
        config.read(config_file)
    except Exception as e:
        logger.error("Failed to read config file %s: %s", config_file, e)
        raise
    
    # SMTP configuration
    smtp_section = 'smtp'
    if smtp_section not in config:
        logger.error("SMTP section not found in config file")
        raise ValueError("Missing SMTP configuration")
    smtp_host = config.get(smtp_section, 'host', fallback='smtp.gmail.com')
    smtp_port = config.getint(smtp_section, 'port', fallback=587)
    username = config.get(smtp_section, 'username', fallback=None)
    password = config.get(smtp_section, 'password', fallback=None)
    if not username or not password:
        logger.error("SMTP username or password not configured")
        raise ValueError("Missing SMTP credentials")
    
    # Email configuration
    email_section = 'email'
    from_email = config.get(email_section, 'from_email', fallback=username)
    
    # Alert threshold
    alert_section = 'alerts'
    aqi_threshold = config.getint(alert_section, 'threshold', fallback=50)
    
    # Read AQI data
    try:
        with open(data_file, 'r') as f:
            data = json.load(f)
    except FileNotFoundError:
        logger.error("Data file not found: %s", data_file)
        raise
    except json.JSONDecodeError as e:
        logger.error("Invalid JSON in data file %s: %s", data_file, e)
        raise
    
    # Extract AQI value
    aqi = None
    # Try common keys
    for key in ['aqi', 'pm25', 'PM25', 'value']:
        if key in data:
            aqi = data[key]
            break
    if aqi is None:
        # Search for first numeric value
        for value in data.values():
            if isinstance(value, (int, float)):
                aqi = value
                break
    if aqi is None:
        logger.error("Could not determine AQI value from data file")
        raise ValueError("No AQI value found")
    
    logger.info("Current AQI: %s, Threshold: %s", aqi, aqi_threshold)
    
    # Check if alert is needed
    if aqi <= aqi_threshold:
        logger.info("AQI below or equal to threshold, no alert sent")
        return
    
    # Compose email
    subject = f"AQI Alert for Mahidol University - AQI: {aqi}"
    body = f"""\
AQI Alert for Mahidol University

Location: {DESCRIPTION}
Coordinates: {LATITUDE}, {LONGITUDE}
Country: {COUNTRY}
State: {STATE}
City: {CITY}

Current AQI (PM2.5): {aqi}

This is an automated alert from the Mahidol AQI monitoring system.
"""
    
    msg = MIMEText(body)
    msg['Subject'] = subject
    msg['From'] = from_email
    msg['To'] = ', '.join(emails)
    
    # Send email
    try:
        with smtplib.SMTP(smtp_host, smtp_port) as server:
            server.starttls()
            server.login(username, password)
            server.sendmail(from_email, emails, msg.as_string())
        logger.info("Alert email sent to %d recipients", len(emails))
    except Exception as e:
        logger.error("Failed to send email: %s", e)
        raise

# Define the DAG
with DAG(
    'mahidol_aqi_pipeline_v2_alert_1',
    default_args=default_args,
    schedule_interval=None,
    catchup=False,
    tags=['environmental_monitoring'],
    doc_md=__doc__,
) as dag:
    alert_email = PythonOperator(
        task_id='alert_email',
        python_callable=send_alert_email,
        op_kwargs={
            'LATITUDE': 13.794606,
            'LONGITUDE': 100.327256,
            'DESCRIPTION': "คณะสิ่งแวดล้อมและทรัพยากรศาสตร์ มหาวิทยาลัยมหิดล",
            'COUNTRY': "Thailand",
            'STATE': "Nakhon Pathom",
            'CITY': "Salaya",
        },
    )