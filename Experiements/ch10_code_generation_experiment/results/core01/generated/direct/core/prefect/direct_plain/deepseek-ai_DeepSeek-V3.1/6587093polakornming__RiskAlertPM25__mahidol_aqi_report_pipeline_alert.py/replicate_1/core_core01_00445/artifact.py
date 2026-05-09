from prefect import flow, task
from prefect.tasks import task_inputs
import json
import smtplib
from email.mime.text import MIMEText
from email.mime.multipart import MIMEMultipart
import configparser
from typing import List

@task
def read_json_data(file_path: str) -> dict:
    """Read AQI data from JSON file."""
    with open(file_path, 'r') as file:
        data = json.load(file)
    return data

@task
def read_email_list(file_path: str) -> List[str]:
    """Read list of email addresses from file."""
    with open(file_path, 'r') as file:
        emails = [line.strip() for line in file if line.strip()]
    return emails

@task
def read_config(file_path: str) -> configparser.ConfigParser:
    """Read configuration from config file."""
    config = configparser.ConfigParser()
    config.read(file_path)
    return config

@task
def send_email_alert(
    aqi_data: dict,
    email_list: List[str],
    config: configparser.ConfigParser,
    latitude: float,
    longitude: float,
    description: str,
    country: str,
    state: str,
    city: str
) -> str:
    """Send email alert based on AQI values."""
    
    # Extract AQI value (assuming structure based on typical AQI data)
    aqi_value = aqi_data.get('aqi', 0)
    
    # Determine alert level
    if aqi_value <= 50:
        alert_level = "Good"
    elif aqi_value <= 100:
        alert_level = "Moderate"
    elif aqi_value <= 150:
        alert_level = "Unhealthy for Sensitive Groups"
    elif aqi_value <= 200:
        alert_level = "Unhealthy"
    elif aqi_value <= 300:
        alert_level = "Very Unhealthy"
    else:
        alert_level = "Hazardous"
    
    # Email configuration
    smtp_server = config.get('email', 'smtp_server', fallback='smtp.gmail.com')
    smtp_port = config.getint('email', 'smtp_port', fallback=587)
    sender_email = config.get('email', 'sender_email')
    sender_password = config.get('email', 'sender_password')
    
    # Create email content
    subject = f"AQI Alert: {alert_level} at {description}"
    
    body = f"""
    AQI Alert Notification
    
    Location: {description}
    Coordinates: {latitude}, {longitude}
    City: {city}, State: {state}, Country: {country}
    
    Current AQI: {aqi_value}
    Alert Level: {alert_level}
    
    Data Source: Mahidol University AQI Monitoring System
    """
    
    # Send emails
    for recipient_email in email_list:
        msg = MIMEMultipart()
        msg['From'] = sender_email
        msg['To'] = recipient_email
        msg['Subject'] = subject
        
        msg.attach(MIMEText(body, 'plain'))
        
        try:
            with smtplib.SMTP(smtp_server, smtp_port) as server:
                server.starttls()
                server.login(sender_email, sender_password)
                server.send_message(msg)
        except Exception as e:
            raise Exception(f"Failed to send email to {recipient_email}: {str(e)}")
    
    return f"Email alerts sent to {len(email_list)} recipients"

@flow
def mahidol_aqi_pipeline_v2_alert_1(
    latitude: float = 13.794606,
    longitude: float = 100.327256,
    description: str = "คณะสิ่งแวดล้อมและทรัพยากรศาสตร์ มหาวิทยาลัยมหิดล",
    country: str = "Thailand",
    state: str = "Nakhon Pathom",
    city: str = "Salaya"
):
    """Mahidol AQI Alert Pipeline - Send email alerts based on AQI data."""
    
    # Read input files
    aqi_data = read_json_data("/opt/airflow/data/tmp_mahidol.json")
    email_list = read_email_list("/opt/airflow/config/pm25_alert_emails.txt")
    config = read_config("/opt/airflow/config/config.conf")
    
    # Send email alerts
    result = send_email_alert(
        aqi_data,
        email_list,
        config,
        latitude,
        longitude,
        description,
        country,
        state,
        city
    )
    
    return result

if __name__ == "__main__":
    # Manual execution - scheduling would be configured via Prefect deployment
    mahidol_aqi_pipeline_v2_alert_1()