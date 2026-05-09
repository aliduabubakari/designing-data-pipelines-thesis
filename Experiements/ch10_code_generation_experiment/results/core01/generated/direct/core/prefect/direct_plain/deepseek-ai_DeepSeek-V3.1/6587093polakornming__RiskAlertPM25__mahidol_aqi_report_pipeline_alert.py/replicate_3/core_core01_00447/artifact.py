import json
import smtplib
from email.mime.text import MIMEText
from email.mime.multipart import MIMEMultipart
from prefect import flow, task
from prefect.tasks import task_inputs
from typing import List

@task
def read_config_file(config_path: str) -> dict:
    """Read configuration from config file"""
    config = {}
    try:
        with open(config_path, 'r') as f:
            for line in f:
                if '=' in line and not line.startswith('#'):
                    key, value = line.strip().split('=', 1)
                    config[key] = value
    except FileNotFoundError:
        print(f"Config file {config_path} not found")
    return config

@task
def read_email_list(email_list_path: str) -> List[str]:
    """Read list of email addresses to notify"""
    emails = []
    try:
        with open(email_list_path, 'r') as f:
            for line in f:
                email = line.strip()
                if email and not email.startswith('#'):
                    emails.append(email)
    except FileNotFoundError:
        print(f"Email list file {email_list_path} not found")
    return emails

@task
def read_aqi_data(aqi_data_path: str) -> dict:
    """Read AQI data from JSON file"""
    try:
        with open(aqi_data_path, 'r') as f:
            return json.load(f)
    except FileNotFoundError:
        print(f"AQI data file {aqi_data_path} not found")
        return {}
    except json.JSONDecodeError:
        print(f"Invalid JSON in {aqi_data_path}")
        return {}

@task
def send_email_alert(config: dict, email_list: List[str], aqi_data: dict, 
                    latitude: float, longitude: float, description: str,
                    country: str, state: str, city: str) -> bool:
    """Send email alert based on AQI data"""
    
    # Extract email configuration
    smtp_server = config.get('SMTP_SERVER', 'smtp.gmail.com')
    smtp_port = int(config.get('SMTP_PORT', '587'))
    username = config.get('SMTP_USERNAME', '')
    password = config.get('SMTP_PASSWORD', '')
    
    # Extract alert thresholds (default values if not specified)
    alert_threshold = int(config.get('ALERT_THRESHOLD', '100'))
    warning_threshold = int(config.get('WARNING_THRESHOLD', '50'))
    
    # Check if we have AQI data
    if not aqi_data:
        print("No AQI data available")
        return False
    
    # Extract AQI value (assuming structure from evidence)
    aqi_value = aqi_data.get('aqi', 0)
    
    # Determine alert level
    if aqi_value >= alert_threshold:
        alert_level = "ALERT"
        subject = f"AQI ALERT: {aqi_value} at {description}"
    elif aqi_value >= warning_threshold:
        alert_level = "WARNING"
        subject = f"AQI Warning: {aqi_value} at {description}"
    else:
        print(f"AQI value {aqi_value} below warning threshold")
        return True  # No alert needed, but successful operation
    
    # Create email content
    message = MIMEMultipart()
    message['From'] = username
    message['To'] = ', '.join(email_list)
    message['Subject'] = subject
    
    body = f"""
    AQI {alert_level}
    
    Location: {description}
    Coordinates: {latitude}, {longitude}
    {city}, {state}, {country}
    
    Current AQI: {aqi_value}
    Alert Threshold: {alert_threshold}
    Warning Threshold: {warning_threshold}
    
    Data source: Mahidol AQI Monitoring System
    """
    
    message.attach(MIMEText(body, 'plain'))
    
    try:
        # Send email
        with smtplib.SMTP(smtp_server, smtp_port) as server:
            server.starttls()
            server.login(username, password)
            server.sendmail(username, email_list, message.as_string())
        print(f"Email alert sent successfully to {len(email_list)} recipients")
        return True
    except Exception as e:
        print(f"Failed to send email: {e}")
        return False

@flow(name="mahidol_aqi_pipeline_v2_alert_1")
def mahidol_aqi_alert_pipeline():
    """Send AQI-based email alerts using Mahidol AQI data"""
    
    # Fixed parameters from evidence
    LATITUDE = 13.794606
    LONGITUDE = 100.327256
    DESCRIPTION = "คณะสิ่งแวดล้อมและทรัพยากรศาสตร์ มหาวิทยาลัยมหิดล"
    COUNTRY = "Thailand"
    STATE = "Nakhon Pathom"
    CITY = "Salaya"
    
    # File paths from evidence
    aqi_data_path = "/opt/airflow/data/tmp_mahidol.json"
    email_list_path = "/opt/airflow/config/pm25_alert_emails.txt"
    config_path = "/opt/airflow/config/config.conf"
    
    # Read configuration and data
    config = read_config_file(config_path)
    email_list = read_email_list(email_list_path)
    aqi_data = read_aqi_data(aqi_data_path)
    
    # Send email alert
    success = send_email_alert(config, email_list, aqi_data, LATITUDE, LONGITUDE, 
                              DESCRIPTION, COUNTRY, STATE, CITY)
    
    return success

if __name__ == "__main__":
    # Manual execution - scheduling would be configured via Prefect deployment
    mahidol_aqi_alert_pipeline()