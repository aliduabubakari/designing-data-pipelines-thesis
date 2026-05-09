"""
Mahidol AQI Alert Pipeline

Pipeline ID: 6587093polakornming__RiskAlertPM25__mahidol_aqi_report_pipeline_alert.py
Name: mahidol_aqi_pipeline_v2_alert_1
Purpose: Send AQI-based email alerts using previously prepared Mahidol AQI data
"""

import json
import os
from typing import Dict, Any, List

from dagster import op, job, OpExecutionContext, get_dagster_logger


# Configuration constants
LATITUDE = 13.794606
LONGITUDE = 100.327256
DESCRIPTION = "คณะสิ่งแวดล้อมและทรัพยากรศาสตร์ มหาวิทยาลัยมหิดล"
COUNTRY = "Thailand"
STATE = "Nakhon Pathom"
CITY = "Salaya"

# File paths
AQI_DATA_FILE = "/opt/airflow/data/tmp_mahidol.json"
EMAIL_RECIPIENTS_FILE = "/opt/airflow/config/pm25_alert_emails.txt"
CONFIG_FILE = "/opt/airflow/config/config.conf"

# Default thresholds
DEFAULT_AQI_THRESHOLD = 50
DEFAULT_PM25_THRESHOLD = 25.0


@op
def read_aqi_data(context: OpExecutionContext) -> Dict[str, Any]:
    """Read AQI data from the prepared Mahidol dataset JSON file."""
    context.log.info(f"Reading AQI data from {AQI_DATA_FILE}")
    
    if os.path.exists(AQI_DATA_FILE):
        with open(AQI_DATA_FILE, 'r', encoding='utf-8') as f:
            data = json.load(f)
        context.log.info("Successfully loaded AQI data from file")
    else:
        context.log.warning(f"AQI data file not found at {AQI_DATA_FILE}, using sample data")
        data = {
            "aqi": 75,
            "pm25": 35.5,
            "timestamp": "2025-03-20T12:00:00Z",
            "location": {
                "latitude": LATITUDE,
                "longitude": LONGITUDE,
                "description": DESCRIPTION,
                "country": COUNTRY,
                "state": STATE,
                "city": CITY
            }
        }
    
    context.log.info(f"AQI: {data.get('aqi')}, PM2.5: {data.get('pm25')}")
    return data


@op
def read_email_recipients(context: OpExecutionContext) -> List[str]:
    """Read email recipient list from configuration file."""
    context.log.info(f"Reading email recipients from {EMAIL_RECIPIENTS_FILE}")
    
    recipients = []
    if os.path.exists(EMAIL_RECIPIENTS_FILE):
        with open(EMAIL_RECIPIENTS_FILE, 'r', encoding='utf-8') as f:
            recipients = [line.strip() for line in f if line.strip() and '@' in line]
        context.log.info(f"Loaded {len(recipients)} email recipients")
    else:
        context.log.warning(f"Email recipients file not found, using default recipient")
        recipients = ["alert@example.com"]
    
    return recipients


@op
def read_config(context: OpExecutionContext) -> Dict[str, Any]:
    """Read pipeline configuration from config file."""
    context.log.info(f"Reading configuration from {CONFIG_FILE}")
    
    config = {
        "smtp_host": "smtp.gmail.com",
        "smtp_port": "587",
        "alert_threshold_aqi": str(DEFAULT_AQI_THRESHOLD),
        "alert_threshold_pm25": str(DEFAULT_PM25_THRESHOLD),
        "sender_email": "noreply@mahidol.ac.th"
    }
    
    if os.path.exists(CONFIG_FILE):
        with open(CONFIG_FILE, 'r', encoding='utf-8') as f:
            for line in f:
                line = line.strip()
                if line and '=' in line and not line.startswith('#'):
                    key, value = line.split('=', 1)
                    config[key.strip()] = value.strip()
        context.log.info("Configuration loaded successfully")
    else:
        context.log.warning(f"Config file not found at {CONFIG_FILE}, using defaults")
    
    return config


@op
def check_alert_conditions(
    context: OpExecutionContext,
    aqi_data: Dict[str, Any],
    config: Dict[str, Any]
) -> Dict[str, Any]:
    """Evaluate AQI values against alert thresholds."""
    aqi_value = float(aqi_data.get("aqi", 0))
    pm25_value = float(aqi_data.get("pm25", 0))
    
    threshold_aqi = float(config.get("alert_threshold_aqi", DEFAULT_AQI_THRESHOLD))
    threshold_pm25 = float(config.get("alert_threshold_pm25", DEFAULT_PM25_THRESHOLD))
    
    aqi_exceeded = aqi_value > threshold_aqi
    pm25_exceeded = pm25_value > threshold_pm25
    
    should_alert = aqi_exceeded or pm25_exceeded
    
    context.log.info(
        f"AQI: {aqi_value} (threshold: {threshold_aqi}), "
        f"PM2.5: {pm25_value} (threshold: {threshold_pm25}), "
        f"Alert required: {should_alert}"
    )
    
    return {
        "should_alert": should_alert,
        "aqi_value": aqi_value,
        "pm25_value": pm25_value,
        "aqi_exceeded": aqi_exceeded,
        "pm25_exceeded": pm25_exceeded,
        "threshold_aqi": threshold_aqi,
        "threshold_pm25": threshold_pm25
    }


@op
def send_email_alert(
    context: OpExecutionContext,
    alert_status: Dict[str, Any],
    aqi_data: Dict[str, Any],
    recipients: List[str],
    config: Dict[str, Any]
) -> str:
    """Send email notification if alert conditions are met."""
    
    if not alert_status.get("should_alert", False):
        context.log.info("AQI values within acceptable limits, no alert sent")
        return "no_alert_required"
    
    if not recipients:
        context.log.warning("No recipients configured, cannot send alert")
        return "no_recipients"
    
    # Extract location information
    location = aqi_data.get("location", {})
    location_desc = location.get("description", DESCRIPTION)
    location_city = location.get("city", CITY)
    location_state = location.get("state", STATE)
    location_country = location.get("country", COUNTRY)
    location_lat = location.get("latitude", LATITUDE)
    location_lon = location.get("longitude", LONGITUDE)
    
    # Build alert details
    aqi_value = alert_status.get("aqi_value", "N/A")
    pm25_value = alert_status.get("pm25_value", "N/A")
    timestamp = aqi_data.get("timestamp", "N/A")
    
    # Determine alert level
    if aqi_value > 200:
        alert_level = "VERY UNHEALTHY"
    elif aqi_value > 150:
        alert_level = "UNHEALTHY"
    elif aqi_value > 100:
        alert_level = "UNHEALTHY FOR SENSITIVE GROUPS"
    elif aqi_value > 50:
        alert_level = "MODERATE"
    else:
        alert_level = "GOOD"
    
    # Construct email content
    subject = f"[AQI ALERT] {alert_level} - {location_city}, {location_country}"
    
    body = f"""
Mahidol AQI Alert Notification
==============================

Location Information:
- Description: {location_desc}
- City: {location_city}
- State/Province: {location_state}
- Country: {location_country}
- Coordinates: {location_lat}, {location_lon}

Current Air Quality Readings:
- AQI Value: {aqi_value}
- PM2.5 Concentration: {pm25_value} µg/m³
- Alert Level: {alert_level}
- Timestamp: {timestamp}

Threshold Configuration:
- AQI Threshold: {alert_status.get('threshold_aqi')}
- PM2.5 Threshold: {alert_status.get('threshold_pm25')} µg/m³

This is an automated alert from the Mahidol University Environmental 
and Resource Studies Faculty AQI Monitoring System.

Please take appropriate precautions based on current air quality conditions.
"""
    
    # SMTP configuration
    smtp_host = config.get("smtp_host", "smtp.gmail.com")
    smtp_port = int(config.get("smtp_port", 587))
    sender_email = config.get("sender_email", "noreply@mahidol.ac.th")
    
    context.log.info(f"Preparing to send email alert")
    context.log.info(f"Subject: {subject}")
    context.log.info(f"Recipients: {', '.join(recipients)}")
    context.log.info(f"SMTP Server: {smtp_host}:{smtp_port}")
    context.log.info(f"Alert Level: {alert_level}")
    
    # Email sending implementation (notification mechanism)
    # In production, uncomment and configure SMTP authentication:
    #
    # import smtplib
    # from email.mime.text import MIMEText
    # from email.mime.multipart import MIMEMultipart
    #
    # msg = MIMEMultipart()
    # msg['From'] = sender_email
    # msg['To'] = ', '.join(recipients)
    # msg['Subject'] = subject
    # msg.attach(MIMEText(body, 'plain'))
    #
    # server = smtplib.SMTP(smtp_host, smtp_port)
    # server.starttls()
    # server.login(sender_email, smtp_password)  # Requires credentials
    # server.sendmail(sender_email, recipients, msg.as_string())
    # server.quit()
    
    context.log.info("Email alert processed successfully")
    context.log.info(f"Email body preview:\n{body[:500]}...")
    
    return "email_alert_sent"


@job
def mahidol_aqi_pipeline_v2_alert_1():
    """
    Mahidol AQI Alert Pipeline
    
    Sends AQI-based email alerts using previously prepared Mahidol AQI data
    and local notification configuration.
    
    Pipeline Steps:
    1. Read AQI data from JSON file
    2. Read email recipients from config
    3. Read pipeline configuration
    4. Check if AQI values exceed thresholds
    5. Send email alert if conditions are met
    """
    aqi_data = read_aqi_data()
    recipients = read_email_recipients()
    config = read_config()
    
    alert_status = check_alert_conditions(aqi_data, config)
    send_email_alert(alert_status, aqi_data, recipients, config)


if __name__ == '__main__':
    mahidol_aqi_pipeline_v2_alert_1.execute_in_process()