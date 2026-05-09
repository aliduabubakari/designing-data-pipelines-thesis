"""
Mahidol AQI Alert Pipeline
Pipeline ID: 6587093polakornming__RiskAlertPM25__mahidol_aqi_report_pipeline_alert.py
Purpose: Send AQI-based email alerts using previously prepared Mahidol AQI data
"""

from prefect import flow, task
import json
import smtplib
from email.mime.text import MIMEText
from email.mime.multipart import MIMEMultipart
from pathlib import Path
from typing import List, Dict, Any, Optional
import configparser


@task(retries=2, retry_delay_seconds=5)
def read_aqi_data(file_path: str) -> Dict[str, Any]:
    """
    Read AQI data from JSON file.
    
    Args:
        file_path: Path to the AQI data JSON file
        
    Returns:
        Dictionary containing AQI data
    """
    path = Path(file_path)
    if not path.exists():
        raise FileNotFoundError(f"AQI data file not found: {file_path}")
    
    with open(path, 'r', encoding='utf-8') as f:
        data = json.load(f)
    
    return data


@task(retries=2, retry_delay_seconds=5)
def read_email_recipients(file_path: str) -> List[str]:
    """
    Read email recipient list from file.
    
    Args:
        file_path: Path to the email recipients file
        
    Returns:
        List of email addresses
    """
    path = Path(file_path)
    if not path.exists():
        raise FileNotFoundError(f"Email recipients file not found: {file_path}")
    
    recipients = []
    with open(path, 'r', encoding='utf-8') as f:
        for line in f:
            email = line.strip()
            if email and '@' in email:
                recipients.append(email)
    
    return recipients


@task(retries=2, retry_delay_seconds=5)
def read_config(file_path: str) -> Dict[str, str]:
    """
    Read configuration from config file.
    
    Args:
        file_path: Path to the configuration file
        
    Returns:
        Dictionary containing configuration values
    """
    path = Path(file_path)
    if not path.exists():
        raise FileNotFoundError(f"Config file not found: {file_path}")
    
    config = configparser.ConfigParser()
    config.read(path)
    
    config_dict = {}
    for section in config.sections():
        for key, value in config.items(section):
            config_dict[f"{section}.{key}"] = value
    
    if 'DEFAULT' in config:
        for key, value in config['DEFAULT'].items():
            config_dict[key] = value
    
    return config_dict


@task
def evaluate_aqi_alert(
    aqi_data: Dict[str, Any],
    threshold: float = 100.0
) -> Dict[str, Any]:
    """
    Evaluate AQI values against threshold to determine alert status.
    
    Args:
        aqi_data: Dictionary containing AQI measurement data
        threshold: AQI threshold value for triggering alerts
        
    Returns:
        Dictionary with alert evaluation results
    """
    aqi_value = aqi_data.get('aqi', aqi_data.get('pm25_aqi', 0))
    
    if isinstance(aqi_value, dict):
        aqi_value = aqi_value.get('value', 0)
    
    try:
        aqi_numeric = float(aqi_value)
    except (TypeError, ValueError):
        aqi_numeric = 0.0
    
    alert_triggered = aqi_numeric >= threshold
    
    aqi_category = "Good"
    if aqi_numeric >= 300:
        aqi_category = "Hazardous"
    elif aqi_numeric >= 200:
        aqi_category = "Very Unhealthy"
    elif aqi_numeric >= 150:
        aqi_category = "Unhealthy"
    elif aqi_numeric >= 100:
        aqi_category = "Unhealthy for Sensitive Groups"
    elif aqi_numeric >= 50:
        aqi_category = "Moderate"
    
    return {
        "aqi_value": aqi_numeric,
        "threshold": threshold,
        "alert_triggered": alert_triggered,
        "category": aqi_category,
        "timestamp": aqi_data.get('timestamp', aqi_data.get('measurement_time', 'N/A'))
    }


@task(retries=3, retry_delay_seconds=10)
def send_email_alert(
    recipients: List[str],
    alert_info: Dict[str, Any],
    location_params: Dict[str, str],
    smtp_server: str = "smtp.gmail.com",
    smtp_port: int = 587,
    sender_email: Optional[str] = None,
    sender_password: Optional[str] = None
) -> bool:
    """
    Send AQI alert email to recipients.
    
    Args:
        recipients: List of email addresses to notify
        alert_info: Dictionary containing AQI alert evaluation results
        location_params: Dictionary with location information
        smtp_server: SMTP server hostname
        smtp_port: SMTP server port
        sender_email: Sender email address
        sender_password: Sender email password/app password
        
    Returns:
        True if email sent successfully
    """
    if not recipients:
        print("No recipients specified, skipping email notification")
        return False
    
    if not alert_info.get("alert_triggered", False):
        print(f"AQI value {alert_info.get('aqi_value')} below threshold, no alert sent")
        return False
    
    description = location_params.get('DESCRIPTION', 'Unknown Location')
    city = location_params.get('CITY', 'Unknown')
    state = location_params.get('STATE', 'Unknown')
    country = location_params.get('COUNTRY', 'Unknown')
    latitude = location_params.get('LATITUDE', 'N/A')
    longitude = location_params.get('LONGITUDE', 'N/A')
    
    aqi_value = alert_info.get('aqi_value', 'N/A')
    aqi_category = alert_info.get('category', 'Unknown')
    threshold = alert_info.get('threshold', 'N/A')
    timestamp = alert_info.get('timestamp', 'N/A')
    
    subject = f"AQI Alert: {aqi_category} Air Quality at {description}"
    
    body = f"""
Air Quality Index (AQI) Alert Notification

Location Information:
- Description: {description}
- City: {city}
- State/Province: {state}
- Country: {country}
- Coordinates: {latitude}, {longitude}

Air Quality Status:
- AQI Value: {aqi_value}
- Category: {aqi_category}
- Alert Threshold: {threshold}
- Measurement Time: {timestamp}

This is an automated alert from the Mahidol AQI Monitoring System.
Please take appropriate precautions based on the air quality level.

---
Mahidol University
Faculty of Environment and Resource Studies
"""
    
    if sender_email is None:
        sender_email = "noreply@mahidol.ac.th"
    
    msg = MIMEMultipart()
    msg['From'] = sender_email
    msg['To'] = ', '.join(recipients)
    msg['Subject'] = subject
    msg.attach(MIMEText(body, 'plain', 'utf-8'))
    
    try:
        if sender_password:
            with smtplib.SMTP(smtp_server, smtp_port) as server:
                server.starttls()
                server.login(sender_email, sender_password)
                server.sendmail(sender_email, recipients, msg.as_string())
                print(f"Email alert sent successfully to {len(recipients)} recipients")
        else:
            print(f"Email notification (simulated - no credentials):")
            print(f"  Subject: {subject}")
            print(f"  Recipients: {recipients}")
            print(f"  AQI Value: {aqi_value}")
        
        return True
        
    except smtplib.SMTPException as e:
        print(f"Failed to send email: {e}")
        raise


@flow(
    name="mahidol_aqi_pipeline_v2_alert_1",
    description="Send AQI-based email alerts using Mahidol AQI data"
)
def mahidol_aqi_alert_pipeline(
    aqi_data_path: str = "/opt/airflow/data/tmp_mahidol.json",
    email_list_path: str = "/opt/airflow/config/pm25_alert_emails.txt",
    config_path: str = "/opt/airflow/config/config.conf",
    latitude: str = "13.794606",
    longitude: str = "100.327256",
    description: str = "คณะสิ่งแวดล้อมและทรัพยากรศาสตร์ มหาวิทยาลัยมหิดล",
    country: str = "Thailand",
    state: str = "Nakhon Pathom",
    city: str = "Salaya",
    aqi_threshold: float = 100.0,
    smtp_server: str = "smtp.gmail.com",
    smtp_port: int = 587,
    sender_email: Optional[str] = None,
    sender_password: Optional[str] = None
) -> Dict[str, Any]:
    """
    Mahidol AQI Alert Pipeline
    
    Sends AQI-based email alerts using previously prepared Mahidol AQI data
    and local notification configuration.
    
    Args:
        aqi_data_path: Path to AQI data JSON file
        email_list_path: Path to email recipients file
        config_path: Path to configuration file
        latitude: Location latitude
        longitude: Location longitude
        description: Location description
        country: Country name
        state: State/province name
        city: City name
        aqi_threshold: AQI threshold for triggering alerts
        smtp_server: SMTP server hostname
        smtp_port: SMTP server port
        sender_email: Email sender address
        sender_password: Email sender password
        
    Returns:
        Dictionary with pipeline execution results
    """
    location_params = {
        "LATITUDE": latitude,
        "LONGITUDE": longitude,
        "DESCRIPTION": description,
        "COUNTRY": country,
        "STATE": state,
        "CITY": city
    }
    
    aqi_data = read_aqi_data(aqi_data_path)
    recipients = read_email_recipients(email_list_path)
    config = read_config(config_path)
    
    sender_email_val = sender_email or config.get('email.sender_email', config.get('sender_email'))
    sender_password_val = sender_password or config.get('email.sender_password', config.get('sender_password'))
    threshold = aqi_threshold
    if 'aqi_threshold' in config:
        try:
            threshold = float(config['aqi_threshold'])
        except ValueError:
            pass
    
    alert_info = evaluate_aqi_alert(aqi_data, threshold=threshold)
    
    email_sent = send_email_alert(
        recipients=recipients,
        alert_info=alert_info,
        location_params=location_params,
        smtp_server=smtp_server,
        smtp_port=smtp_port,
        sender_email=sender_email_val,
        sender_password=sender_password_val
    )
    
    return {
        "status": "completed",
        "alert_triggered": alert_info.get("alert_triggered", False),
        "aqi_value": alert_info.get("aqi_value"),
        "aqi_category": alert_info.get("category"),
        "email_sent": email_sent,
        "recipients_count": len(recipients)
    }


if __name__ == '__main__':
    result = mahidol_aqi_alert_pipeline()
    print(f"Pipeline completed: {result}")

# Deployment scheduling note:
# This pipeline is configured for manual execution (schedule_type: manual).
# To deploy with a schedule, use:
#   prefect deployment build mahidol_aqi_pipeline.py:mahidol_aqi_alert_pipeline -n "mahidol-aqi-alert" --apply
# For scheduled execution, add --cron "0 8 * * *" for daily 8 AM runs, or
# --interval 3600 for hourly execution.