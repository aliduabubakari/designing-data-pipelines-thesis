import json
import smtplib
from email.mime.text import MIMEText
from email.mime.multipart import MIMEMultipart
from pathlib import Path
from typing import Dict, List, Any

from prefect import flow, task


@task
def send_aqi_alert_email(
    latitude: float = 13.794606,
    longitude: float = 100.327256,
    description: str = "คณะสิ่งแวดล้อมและทรัพยากรศาสตร์ มหาวิทยาลัยมหิดล",
    country: str = "Thailand",
    state: str = "Nakhon Pathom",
    city: str = "Salaya"
) -> Dict[str, Any]:
    """Send email alerts based on AQI values in the prepared Mahidol dataset."""
    
    # File paths
    data_file = Path("/opt/airflow/data/tmp_mahidol.json")
    emails_file = Path("/opt/airflow/config/pm25_alert_emails.txt")
    config_file = Path("/opt/airflow/config/config.conf")
    
    # Load AQI data
    try:
        with open(data_file, 'r', encoding='utf-8') as f:
            aqi_data = json.load(f)
    except FileNotFoundError:
        raise FileNotFoundError(f"AQI data file not found: {data_file}")
    except json.JSONDecodeError:
        raise ValueError(f"Invalid JSON in AQI data file: {data_file}")
    
    # Load email recipients
    try:
        with open(emails_file, 'r', encoding='utf-8') as f:
            email_recipients = [line.strip() for line in f if line.strip()]
    except FileNotFoundError:
        raise FileNotFoundError(f"Email list file not found: {emails_file}")
    
    # Load configuration (assuming simple key=value format)
    config = {}
    try:
        with open(config_file, 'r', encoding='utf-8') as f:
            for line in f:
                if '=' in line and not line.strip().startswith('#'):
                    key, value = line.strip().split('=', 1)
                    config[key.strip()] = value.strip()
    except FileNotFoundError:
        raise FileNotFoundError(f"Configuration file not found: {config_file}")
    
    # Extract email configuration
    smtp_host = config.get('smtp_host', 'smtp.gmail.com')
    smtp_port = int(config.get('smtp_port', '587'))
    smtp_user = config.get('smtp_user')
    smtp_password = config.get('smtp_password')
    
    if not smtp_user or not smtp_password:
        raise ValueError("SMTP credentials not found in configuration")
    
    # Determine AQI level and prepare alert message
    pm25_value = aqi_data.get('pm25', 0)
    aqi_level = get_aqi_level(pm25_value)
    
    # Prepare email content
    subject = f"AQI Alert: {aqi_level['level']} - {city}, {state}"
    
    body = f"""
Mahidol University AQI Alert Report

Location: {description}
Coordinates: {latitude}, {longitude}
{city}, {state}, {country}

Current PM2.5: {pm25_value} μg/m³
AQI Level: {aqi_level['level']}
Health Impact: {aqi_level['health_impact']}

Recommendation: {aqi_level['recommendation']}

---
This is an automated alert from the Mahidol AQI Monitoring System.
"""
    
    # Send email to all recipients
    sent_emails = []
    failed_emails = []
    
    try:
        with smtplib.SMTP(smtp_host, smtp_port) as server:
            server.starttls()
            server.login(smtp_user, smtp_password)
            
            for recipient in email_recipients:
                try:
                    msg = MIMEMultipart()
                    msg['From'] = smtp_user
                    msg['To'] = recipient
                    msg['Subject'] = subject
                    msg.attach(MIMEText(body, 'plain', 'utf-8'))
                    
                    server.send_message(msg)
                    sent_emails.append(recipient)
                except Exception as e:
                    failed_emails.append({"recipient": recipient, "error": str(e)})
    
    except Exception as e:
        raise RuntimeError(f"Failed to connect to SMTP server: {str(e)}")
    
    return {
        "status": "completed",
        "pm25_value": pm25_value,
        "aqi_level": aqi_level['level'],
        "sent_emails": sent_emails,
        "failed_emails": failed_emails,
        "total_recipients": len(email_recipients)
    }


def get_aqi_level(pm25_value: float) -> Dict[str, str]:
    """Determine AQI level based on PM2.5 value."""
    if pm25_value <= 12:
        return {
            "level": "Good",
            "health_impact": "Air quality is satisfactory",
            "recommendation": "Enjoy outdoor activities"
        }
    elif pm25_value <= 35.4:
        return {
            "level": "Moderate",
            "health_impact": "Air quality is acceptable",
            "recommendation": "Unusually sensitive people should consider limiting prolonged outdoor exertion"
        }
    elif pm25_value <= 55.4:
        return {
            "level": "Unhealthy for Sensitive Groups",
            "health_impact": "Members of sensitive groups may experience health effects",
            "recommendation": "Sensitive groups should limit prolonged outdoor exertion"
        }
    elif pm25_value <= 150.4:
        return {
            "level": "Unhealthy",
            "health_impact": "Everyone may begin to experience health effects",
            "recommendation": "Limit prolonged outdoor exertion"
        }
    elif pm25_value <= 250.4:
        return {
            "level": "Very Unhealthy",
            "health_impact": "Health warnings of emergency conditions",
            "recommendation": "Avoid prolonged outdoor exertion"
        }
    else:
        return {
            "level": "Hazardous",
            "health_impact": "Emergency conditions",
            "recommendation": "Everyone should avoid outdoor exertion"
        }


@flow(name="mahidol_aqi_pipeline_v2_alert_1")
def mahidol_aqi_alert_pipeline() -> Dict[str, Any]:
    """Send AQI-based email alerts using Mahidol AQI data."""
    
    # Execute the alert email task
    result = send_aqi_alert_email()
    
    return result


if __name__ == "__main__":
    # For manual execution - deployment scheduling would be configured separately
    mahidol_aqi_alert_pipeline()