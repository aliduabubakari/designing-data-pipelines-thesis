from prefect import flow, task
from prefect.tasks import task_input_hash
from typing import List, Dict, Any
import json
import smtplib
from email.mime.text import MIMEText
from email.mime.multipart import MIMEMultipart
import os
from datetime import datetime
import logging

# Configure logging
logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)

@task(cache_key_fn=task_input_hash, retries=2, retry_delay_seconds=10)
def load_aqi_data(file_path: str) -> Dict[str, Any]:
    """Load AQI data from JSON file."""
    try:
        with open(file_path, 'r') as f:
            data = json.load(f)
        logger.info(f"Successfully loaded AQI data from {file_path}")
        return data
    except FileNotFoundError:
        logger.error(f"AQI data file not found: {file_path}")
        raise
    except json.JSONDecodeError:
        logger.error(f"Invalid JSON in file: {file_path}")
        raise

@task(cache_key_fn=task_input_hash, retries=2, retry_delay_seconds=10)
def load_email_config(config_file: str) -> Dict[str, str]:
    """Load email configuration from config file."""
    config = {}
    try:
        with open(config_file, 'r') as f:
            for line in f:
                line = line.strip()
                if line and not line.startswith('#'):
                    if '=' in line:
                        key, value = line.split('=', 1)
                        config[key.strip()] = value.strip()
        logger.info(f"Loaded email configuration from {config_file}")
        return config
    except FileNotFoundError:
        logger.error(f"Config file not found: {config_file}")
        raise

@task(cache_key_fn=task_input_hash, retries=2, retry_delay_seconds=10)
def load_alert_recipients(recipients_file: str) -> List[str]:
    """Load email recipients from file."""
    recipients = []
    try:
        with open(recipients_file, 'r') as f:
            for line in f:
                email = line.strip()
                if email and not email.startswith('#'):
                    recipients.append(email)
        logger.info(f"Loaded {len(recipients)} alert recipients from {recipients_file}")
        return recipients
    except FileNotFoundError:
        logger.error(f"Recipients file not found: {recipients_file}")
        raise

@task(retries=3, retry_delay_seconds=30)
def send_email_alert(
    aqi_data: Dict[str, Any],
    recipients: List[str],
    email_config: Dict[str, str],
    latitude: float = 13.794606,
    longitude: float = 100.327256,
    description: str = "คณะสิ่งแวดล้อมและทรัพยากรศาสตร์ มหาวิทยาลัยมหิดล",
    country: str = "Thailand",
    state: str = "Nakhon Pathom",
    city: str = "Salaya"
) -> str:
    """Send email alert based on AQI values."""
    
    # Extract AQI value from data
    # Assuming structure: {"aqi": value, "timestamp": "...", ...}
    aqi_value = aqi_data.get('aqi', 0)
    timestamp = aqi_data.get('timestamp', datetime.now().isoformat())
    
    # Determine alert level
    if aqi_value <= 50:
        alert_level = "Good"
        color = "green"
    elif aqi_value <= 100:
        alert_level = "Moderate"
        color = "yellow"
    elif aqi_value <= 150:
        alert_level = "Unhealthy for Sensitive Groups"
        color = "orange"
    elif aqi_value <= 200:
        alert_level = "Unhealthy"
        color = "red"
    elif aqi_value <= 300:
        alert_level = "Very Unhealthy"
        color = "purple"
    else:
        alert_level = "Hazardous"
        color = "maroon"
    
    # Prepare email content
    subject = f"AQI Alert: {alert_level} ({aqi_value}) at {description}"
    
    html_content = f"""
    <html>
    <body>
        <h2 style="color: {color};">AQI Alert: {alert_level}</h2>
        <p><strong>Location:</strong> {description}</p>
        <p><strong>Coordinates:</strong> {latitude}, {longitude}</p>
        <p><strong>Address:</strong> {city}, {state}, {country}</p>
        <p><strong>AQI Value:</strong> <span style="color: {color}; font-weight: bold;">{aqi_value}</span></p>
        <p><strong>Alert Level:</strong> <span style="color: {color}; font-weight: bold;">{alert_level}</span></p>
        <p><strong>Timestamp:</strong> {timestamp}</p>
        <hr>
        <p>This is an automated alert from Mahidol University Environmental Monitoring System.</p>
    </body>
    </html>
    """
    
    # Get email configuration
    smtp_server = email_config.get('smtp_server', 'smtp.gmail.com')
    smtp_port = int(email_config.get('smtp_port', 587))
    sender_email = email_config.get('sender_email', '')
    sender_password = email_config.get('sender_password', '')
    
    if not sender_email or not sender_password:
        raise ValueError("Email credentials not configured")
    
    # Create message
    msg = MIMEMultipart('alternative')
    msg['Subject'] = subject
    msg['From'] = sender_email
    msg['To'] = ', '.join(recipients)
    
    # Attach HTML content
    html_part = MIMEText(html_content, 'html')
    msg.attach(html_part)
    
    # Send email
    try:
        with smtplib.SMTP(smtp_server, smtp_port) as server:
            server.starttls()
            server.login(sender_email, sender_password)
            server.send_message(msg)
        
        logger.info(f"Successfully sent AQI alert email to {len(recipients)} recipients")
        return f"Email alert sent successfully to {len(recipients)} recipients"
        
    except Exception as e:
        logger.error(f"Failed to send email alert: {str(e)}")
        raise

@flow(name="mahidol_aqi_pipeline_v2_alert_1", log_prints=True)
def mahidol_aqi_pipeline_v2_alert_1(
    aqi_data_path: str = "/opt/airflow/data/tmp_mahidol.json",
    recipients_file: str = "/opt/airflow/config/pm25_alert_emails.txt",
    config_file: str = "/opt/airflow/config/config.conf",
    latitude: float = 13.794606,
    longitude: float = 100.327256,
    description: str = "คณะสิ่งแวดล้อมและทรัพยากรศาสตร์ มหาวิทยาลัยมหิดล",
    country: str = "Thailand",
    state: str = "Nakhon Pathom",
    city: str = "Salaya"
):
    """
    Mahidol AQI Alert Pipeline - Send email alerts based on AQI values.
    """
    logger.info("Starting Mahidol AQI Alert Pipeline")
    
    # Load data and configuration
    aqi_data = load_aqi_data(aqi_data_path)
    email_config = load_email_config(config_file)
    recipients = load_alert_recipients(recipients_file)
    
    # Send email alert
    result = send_email_alert(
        aqi_data=aqi_data,
        recipients=recipients,
        email_config=email_config,
        latitude=latitude,
        longitude=longitude,
        description=description,
        country=country,
        state=state,
        city=city
    )
    
    logger.info(f"Pipeline completed: {result}")
    return result

if __name__ == "__main__":
    # Manual execution - for scheduled runs, deploy with Prefect Cloud/Server
    # Schedule type: manual (as per pipeline description)
    # Start date: 2025-03-20
    # Catchup/backfill: false
    
    mahidol_aqi_pipeline_v2_alert_1()