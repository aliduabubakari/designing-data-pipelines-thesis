from prefect import flow, task
from prefect.tasks import task_input_hash
import json
import smtplib
from email.mime.text import MIMEText
from email.mime.multipart import MIMEMultipart
import configparser
from typing import List
import logging

logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)

@task(cache_key_fn=task_input_hash)
def read_aqi_data(file_path: str) -> dict:
    """Read AQI data from JSON file."""
    try:
        with open(file_path, 'r') as f:
            data = json.load(f)
        logger.info(f"Successfully read AQI data from {file_path}")
        return data
    except Exception as e:
        logger.error(f"Failed to read AQI data: {e}")
        raise

@task(cache_key_fn=task_input_hash)
def read_email_list(file_path: str) -> List[str]:
    """Read list of email recipients from file."""
    try:
        with open(file_path, 'r') as f:
            emails = [line.strip() for line in f if line.strip()]
        logger.info(f"Read {len(emails)} email recipients from {file_path}")
        return emails
    except Exception as e:
        logger.error(f"Failed to read email list: {e}")
        raise

@task(cache_key_fn=task_input_hash)
def read_config(file_path: str) -> configparser.ConfigParser:
    """Read configuration file."""
    config = configparser.ConfigParser()
    try:
        config.read(file_path)
        logger.info(f"Successfully read config from {file_path}")
        return config
    except Exception as e:
        logger.error(f"Failed to read config: {e}")
        raise

@task
def check_aqi_threshold(aqi_data: dict, config: configparser.ConfigParser) -> bool:
    """Check if AQI exceeds alert threshold."""
    try:
        # Assuming AQI value is stored under 'aqi' key
        current_aqi = aqi_data.get('aqi', 0)
        
        # Get threshold from config, default to 100 if not specified
        alert_threshold = config.getint('ALERT', 'threshold', fallback=100)
        
        alert_needed = current_aqi >= alert_threshold
        logger.info(f"Current AQI: {current_aqi}, Threshold: {alert_threshold}, Alert needed: {alert_needed}")
        return alert_needed
    except Exception as e:
        logger.error(f"Failed to check AQI threshold: {e}")
        return False

@task
def send_email_alert(
    aqi_data: dict,
    recipient_emails: List[str],
    config: configparser.ConfigParser,
    latitude: float = 13.794606,
    longitude: float = 100.327256,
    description: str = "คณะสิ่งแวดล้อมและทรัพยากรศาสตร์ มหาวิทยาลัยมหิดล",
    country: str = "Thailand",
    state: str = "Nakhon Pathom",
    city: str = "Salaya"
) -> bool:
    """Send email alert with AQI information."""
    try:
        # Get email configuration
        smtp_server = config.get('EMAIL', 'smtp_server', fallback='smtp.gmail.com')
        smtp_port = config.getint('EMAIL', 'smtp_port', fallback=587)
        sender_email = config.get('EMAIL', 'sender_email')
        sender_password = config.get('EMAIL', 'sender_password')
        
        # Create email content
        current_aqi = aqi_data.get('aqi', 'N/A')
        alert_threshold = config.getint('ALERT', 'threshold', fallback=100)
        
        subject = f"AQI Alert: {current_aqi} at {description}"
        
        body = f"""
        AQI Alert Notification
        
        Location: {description}
        Coordinates: {latitude}, {longitude}
        City: {city}, State: {state}, Country: {country}
        
        Current AQI: {current_aqi}
        Alert Threshold: {alert_threshold}
        
        Time: {aqi_data.get('timestamp', 'N/A')}
        
        This is an automated alert from Mahidol AQI Monitoring System.
        """
        
        # Create message
        msg = MIMEMultipart()
        msg['From'] = sender_email
        msg['To'] = ', '.join(recipient_emails)
        msg['Subject'] = subject
        msg.attach(MIMEText(body, 'plain'))
        
        # Send email
        with smtplib.SMTP(smtp_server, smtp_port) as server:
            server.starttls()
            server.login(sender_email, sender_password)
            server.send_message(msg)
        
        logger.info(f"Successfully sent AQI alert email to {len(recipient_emails)} recipients")
        return True
        
    except Exception as e:
        logger.error(f"Failed to send email alert: {e}")
        return False

@flow(name="mahidol_aqi_pipeline_v2_alert_1")
def mahidol_aqi_pipeline_v2_alert_1():
    """Main flow for Mahidol AQI Alert Pipeline."""
    
    # File paths
    aqi_data_path = "/opt/airflow/data/tmp_mahidol.json"
    email_list_path = "/opt/airflow/config/pm25_alert_emails.txt"
    config_path = "/opt/airflow/config/config.conf"
    
    # Read inputs
    aqi_data = read_aqi_data(aqi_data_path)
    recipient_emails = read_email_list(email_list_path)
    config = read_config(config_path)
    
    # Check if alert is needed
    alert_needed = check_aqi_threshold(aqi_data, config)
    
    # Send email alert if threshold exceeded
    if alert_needed:
        email_sent = send_email_alert(
            aqi_data=aqi_data,
            recipient_emails=recipient_emails,
            config=config,
            latitude=13.794606,
            longitude=100.327256,
            description="คณะสิ่งแวดล้อมและทรัพยากรศาสตร์ มหาวิทยาลัยมหิดล",
            country="Thailand",
            state="Nakhon Pathom",
            city="Salaya"
        )
        
        if email_sent:
            logger.info("AQI alert email sent successfully")
        else:
            logger.error("Failed to send AQI alert email")
    else:
        logger.info("AQI below threshold, no alert sent")

if __name__ == "__main__":
    # Schedule type: manual (no automatic scheduling configured)
    # Deployment scheduling would be configured separately via Prefect deployment
    mahidol_aqi_pipeline_v2_alert_1()