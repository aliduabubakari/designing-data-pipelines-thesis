import json
import smtplib
from email.mime.text import MIMEText
from email.mime.multipart import MIMEMultipart
from pathlib import Path
from typing import List, Dict, Any

from prefect import flow, task
from prefect.tasks import task_input_hash
from datetime import datetime


@task(cache_key_fn=task_input_hash)
def load_aqi_data(file_path: str) -> Dict[str, Any]:
    """Load AQI data from JSON file."""
    try:
        with open(file_path, 'r') as f:
            data = json.load(f)
        return data
    except FileNotFoundError:
        raise FileNotFoundError(f"AQI data file not found: {file_path}")
    except json.JSONDecodeError:
        raise ValueError(f"Invalid JSON in file: {file_path}")


@task(cache_key_fn=task_input_hash)
def load_email_list(file_path: str) -> List[str]:
    """Load list of email addresses to alert."""
    try:
        with open(file_path, 'r') as f:
            emails = [line.strip() for line in f if line.strip()]
        return emails
    except FileNotFoundError:
        raise FileNotFoundError(f"Email list file not found: {file_path}")


@task(cache_key_fn=task_input_hash)
def load_config(file_path: str) -> Dict[str, str]:
    """Load configuration from config file."""
    config = {}
    try:
        with open(file_path, 'r') as f:
            for line in f:
                line = line.strip()
                if line and not line.startswith('#'):
                    if '=' in line:
                        key, value = line.split('=', 1)
                        config[key.strip()] = value.strip()
        return config
    except FileNotFoundError:
        raise FileNotFoundError(f"Config file not found: {file_path}")


@task
def check_aqi_thresholds(aqi_data: Dict[str, Any], 
                         latitude: float = 13.794606,
                         longitude: float = 100.327256,
                         description: str = "คณะสิ่งแวดล้อมและทรัพยากรศาสตร์ มหาวิทยาลัยมหิดล",
                         country: str = "Thailand",
                         state: str = "Nakhon Pathom",
                         city: str = "Salaya") -> Dict[str, Any]:
    """Check AQI values against thresholds and prepare alert data."""
    
    # Extract AQI value from data structure
    # Assuming structure might contain PM2.5 or AQI values
    aqi_value = None
    
    # Try different possible keys in the data
    possible_keys = ['pm25', 'PM25', 'aqi', 'AQI', 'value', 'current_aqi']
    for key in possible_keys:
        if key in aqi_data:
            aqi_value = aqi_data[key]
            break
    
    if aqi_value is None:
        # Try nested structure
        if 'data' in aqi_data and isinstance(aqi_data['data'], dict):
            for key in possible_keys:
                if key in aqi_data['data']:
                    aqi_value = aqi_data['data'][key]
                    break
    
    if aqi_value is None:
        aqi_value = aqi_data.get('current', {}).get('pollution', {}).get('aqius', None)
    
    # Default threshold levels (can be overridden by config)
    thresholds = {
        'good': 50,
        'moderate': 100,
        'unhealthy': 150,
        'very_unhealthy': 200,
        'hazardous': 300
    }
    
    # Determine alert level
    alert_level = "good"
    if aqi_value is not None:
        if aqi_value >= thresholds['hazardous']:
            alert_level = "hazardous"
        elif aqi_value >= thresholds['very_unhealthy']:
            alert_level = "very_unhealthy"
        elif aqi_value >= thresholds['unhealthy']:
            alert_level = "unhealthy"
        elif aqi_value >= thresholds['moderate']:
            alert_level = "moderate"
        else:
            alert_level = "good"
    
    alert_data = {
        'aqi_value': aqi_value,
        'alert_level': alert_level,
        'location': {
            'latitude': latitude,
            'longitude': longitude,
            'description': description,
            'country': country,
            'state': state,
            'city': city
        },
        'timestamp': datetime.now().isoformat(),
        'thresholds': thresholds
    }
    
    return alert_data


@task
def send_email_alert(alert_data: Dict[str, Any],
                     email_list: List[str],
                     config: Dict[str, str]) -> Dict[str, Any]:
    """Send email alert based on AQI data."""
    
    # Extract email configuration
    smtp_server = config.get('SMTP_SERVER', 'smtp.gmail.com')
    smtp_port = int(config.get('SMTP_PORT', '587'))
    sender_email = config.get('SENDER_EMAIL', '')
    sender_password = config.get('SENDER_PASSWORD', '')
    
    if not sender_email or not sender_password:
        raise ValueError("Email credentials not configured")
    
    # Prepare email content
    subject = f"AQI Alert - {alert_data['location']['description']}"
    
    # Create email body
    body = f"""
    AQI Alert Notification
    
    Location: {alert_data['location']['description']}
    Coordinates: {alert_data['location']['latitude']}, {alert_data['location']['longitude']}
    City: {alert_data['location']['city']}, {alert_data['location']['state']}
    Country: {alert_data['location']['country']}
    
    Current AQI: {alert_data['aqi_value']}
    Alert Level: {alert_data['alert_level'].upper()}
    
    Thresholds:
    - Good: < {alert_data['thresholds']['good']}
    - Moderate: {alert_data['thresholds']['good']} - {alert_data['thresholds']['moderate']-1}
    - Unhealthy: {alert_data['thresholds']['moderate']} - {alert_data['thresholds']['unhealthy']-1}
    - Very Unhealthy: {alert_data['thresholds']['unhealthy']} - {alert_data['thresholds']['very_unhealthy']-1}
    - Hazardous: >= {alert_data['thresholds']['very_unhealthy']}
    
    Time: {alert_data['timestamp']}
    
    This is an automated alert from the Mahidol AQI Monitoring System.
    """
    
    # Create message
    msg = MIMEMultipart()
    msg['From'] = sender_email
    msg['To'] = ', '.join(email_list)
    msg['Subject'] = subject
    
    msg.attach(MIMEText(body, 'plain'))
    
    # Send email
    results = {
        'sent': False,
        'recipients': len(email_list),
        'error': None
    }
    
    try:
        with smtplib.SMTP(smtp_server, smtp_port) as server:
            server.starttls()
            server.login(sender_email, sender_password)
            server.send_message(msg)
        results['sent'] = True
    except Exception as e:
        results['error'] = str(e)
        raise
    
    return results


@flow(name="mahidol_aqi_pipeline_v2_alert_1")
def mahidol_aqi_pipeline_v2_alert_1(
    aqi_data_path: str = "/opt/airflow/data/tmp_mahidol.json",
    email_list_path: str = "/opt/airflow/config/pm25_alert_emails.txt",
    config_path: str = "/opt/airflow/config/config.conf",
    latitude: float = 13.794606,
    longitude: float = 100.327256,
    description: str = "คณะสิ่งแวดล้อมและทรัพยากรศาสตร์ มหาวิทยาลัยมหิดล",
    country: str = "Thailand",
    state: str = "Nakhon Pathom",
    city: str = "Salaya"
) -> Dict[str, Any]:
    """
    Mahidol AQI Alert Pipeline - Send email alerts based on AQI values.
    
    This pipeline loads AQI data, checks against thresholds, and sends email alerts.
    """
    
    # Load data and configuration
    aqi_data = load_aqi_data(aqi_data_path)
    email_list = load_email_list(email_list_path)
    config = load_config(config_path)
    
    # Check AQI thresholds
    alert_data = check_aqi_thresholds(
        aqi_data=aqi_data,
        latitude=latitude,
        longitude=longitude,
        description=description,
        country=country,
        state=state,
        city=city
    )
    
    # Send email alert
    email_result = send_email_alert(
        alert_data=alert_data,
        email_list=email_list,
        config=config
    )
    
    # Return pipeline results
    return {
        'alert_data': alert_data,
        'email_result': email_result,
        'timestamp': datetime.now().isoformat()
    }


if __name__ == "__main__":
    # Manual execution - no scheduling configured
    # For production deployment, consider adding a schedule via Prefect deployment
    result = mahidol_aqi_pipeline_v2_alert_1()
    print(f"Pipeline completed: {result}")