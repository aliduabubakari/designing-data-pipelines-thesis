"""
Mahidol AQI Alert Pipeline
Pipeline ID: 6587093polakornming__RiskAlertPM25__mahidol_aqi_report_pipeline_alert.py
Name: mahidol_aqi_pipeline_v2_alert_1
Purpose: Send AQI-based email alerts using previously prepared Mahidol AQI data
"""

import json
import smtplib
from email.mime.text import MIMEText
from email.mime.multipart import MIMEMultipart
from pathlib import Path
from typing import Dict, Any, List, Tuple

from prefect import flow, task, get_run_logger


# Configuration constants
AQI_DATA_PATH = "/opt/airflow/data/tmp_mahidol.json"
EMAIL_RECIPIENTS_PATH = "/opt/airflow/config/pm25_alert_emails.txt"
CONFIG_PATH = "/opt/airflow/config/config.conf"

# Location parameters
LATITUDE = 13.794606
LONGITUDE = 100.327256
DESCRIPTION = "คณะสิ่งแวดล้อมและทรัพยากรศาสตร์ มหาวิทยาลัยมหิดล"
COUNTRY = "Thailand"
STATE = "Nakhon Pathom"
CITY = "Salaya"

# Email configuration
SMTP_SERVER = "smtp.gmail.com"
SMTP_PORT = 587
DEFAULT_SENDER = "alerts@mahidol.ac.th"
DEFAULT_SMTP_USER = "alerts@mahidol.ac.th"


@task
def read_aqi_data(file_path: str) -> Dict[str, Any]:
    """Read AQI data from JSON file."""
    logger = get_run_logger()
    
    path = Path(file_path)
    if not path.exists():
        logger.warning(f"AQI data file not found: {file_path}, using empty data")
        return {"aqi_value": 0, "pm25_value": 0, "timestamp": None, "location": CITY}
    
    with open(path, 'r', encoding='utf-8') as f:
        data = json.load(f)
    
    logger.info(f"Successfully read AQI data from {file_path}")
    return data


@task
def read_email_recipients(file_path: str) -> List[str]:
    """Read email recipient list from file."""
    logger = get_run_logger()
    
    path = Path(file_path)
    if not path.exists():
        logger.warning(f"Email recipients file not found: {file_path}")
        return []
    
    with open(path, 'r', encoding='utf-8') as f:
        recipients = [line.strip() for line in f if line.strip() and not line.startswith('#')]
    
    logger.info(f"Read {len(recipients)} email recipients")
    return recipients


@task
def read_config(file_path: str) -> Dict[str, str]:
    """Read configuration file in key=value format."""
    logger = get_run_logger()
    
    path = Path(file_path)
    if not path.exists():
        logger.warning(f"Config file not found: {file_path}, using defaults")
        return {}
    
    config = {}
    with open(path, 'r', encoding='utf-8') as f:
        for line in f:
            line = line.strip()
            if line and '=' in line and not line.startswith('#'):
                key, value = line.split('=', 1)
                config[key.strip()] = value.strip()
    
    logger.info(f"Successfully read config from {file_path}")
    return config


@task
def evaluate_aqi_alert(
    aqi_data: Dict[str, Any],
    config: Dict[str, str]
) -> Tuple[bool, float, float, str]:
    """Evaluate AQI values against alert threshold."""
    logger = get_run_logger()
    
    threshold = int(config.get('aqi_alert_threshold', 100))
    
    aqi_value = float(aqi_data.get('aqi_value', 0))
    pm25_value = float(aqi_data.get('pm25_value', 0))
    timestamp = aqi_data.get('timestamp', None)
    
    if aqi_value <= 50:
        category = "Good"
        color = "Green"
    elif aqi_value <= 100:
        category = "Moderate"
        color = "Yellow"
    elif aqi_value <= 150:
        category = "Unhealthy for Sensitive Groups"
        color = "Orange"
    elif aqi_value <= 200:
        category = "Unhealthy"
        color = "Red"
    elif aqi_value <= 300:
        category = "Very Unhealthy"
        color = "Purple"
    else:
        category = "Hazardous"
        color = "Maroon"
    
    should_alert = aqi_value >= threshold
    
    logger.info(f"AQI: {aqi_value}, PM2.5: {pm25_value}, Category: {category}")
    logger.info(f"Alert threshold: {threshold}, Alert triggered: {should_alert}")
    
    return should_alert, aqi_value, pm25_value, category


@task
def send_email_alert(
    recipients: List[str],
    aqi_value: float,
    pm25_value: float,
    category: str,
    config: Dict[str, str]
) -> bool:
    """Send AQI alert email to recipients via Gmail SMTP."""
    logger = get_run_logger()
    
    if not recipients:
        logger.warning("No recipients configured, skipping email alert")
        return False
    
    sender_email = config.get('smtp_sender', DEFAULT_SENDER)
    smtp_user = config.get('smtp_user', DEFAULT_SMTP_USER)
    smtp_password = config.get('smtp_password', '')
    
    if not smtp_password:
        logger.warning("No SMTP password configured, email may fail authentication")
    
    subject = f"[AQI Alert] {CITY}, {STATE} - AQI: {aqi_value:.0f} ({category})"
    
    body = f"""
Mahidol University - Air Quality Index Alert
=============================================

Location Information:
  {DESCRIPTION}
  {CITY}, {STATE}, {COUNTRY}
  Coordinates: {LATITUDE}, {LONGITUDE}

Current Air Quality Status:
  AQI Value: {aqi_value:.1f}
  PM2.5 Concentration: {pm25_value:.1f} µg/m³
  Category: {category}

Health Advisory:
"""
    
    if aqi_value <= 50:
        body += "  Air quality is satisfactory and poses little or no health risk.\n"
    elif aqi_value <= 100:
        body += "  Air quality is acceptable. Unusually sensitive people should consider reducing prolonged outdoor exertion.\n"
    elif aqi_value <= 150:
        body += "  Sensitive groups (children, elderly, people with respiratory conditions) may experience health effects. Limit prolonged outdoor exertion.\n"
    elif aqi_value <= 200:
        body += "  Everyone may begin to experience health effects. Sensitive groups should limit outdoor exertion.\n"
    elif aqi_value <= 300:
        body += "  Health alert: Everyone may experience serious health effects. Avoid outdoor activities.\n"
    else:
        body += "  Health emergency: Everyone is at risk. Stay indoors and avoid all outdoor activities.\n"
    
    body += """
---
This is an automated alert from the Mahidol AQI Monitoring System.
Faculty of Environment and Resource Studies, Mahidol University
"""
    
    try:
        msg = MIMEMultipart()
        msg['From'] = sender_email
        msg['To'] = ', '.join(recipients)
        msg['Subject'] = subject
        msg.attach(MIMEText(body, 'plain', 'utf-8'))
        
        with smtplib.SMTP(SMTP_SERVER, SMTP_PORT) as server:
            server.starttls()
            if smtp_user and smtp_password:
                server.login(smtp_user, smtp_password)
            server.sendmail(sender_email, recipients, msg.as_string())
        
        logger.info(f"Email alert sent successfully to {len(recipients)} recipients")
        return True
        
    except smtplib.SMTPAuthenticationError as e:
        logger.error(f"SMTP authentication failed: {e}")
        return False
    except smtplib.SMTPException as e:
        logger.error(f"SMTP error occurred: {e}")
        return False
    except Exception as e:
        logger.error(f"Failed to send email alert: {e}")
        return False


@task
def log_alert_result(
    alert_sent: bool,
    aqi_value: float,
    pm25_value: float,
    category: str,
    recipients_count: int
) -> Dict[str, Any]:
    """Log and return the final alert result."""
    logger = get_run_logger()
    
    result = {
        "status": "completed",
        "alert_sent": alert_sent,
        "aqi_value": aqi_value,
        "pm25_value": pm25_value,
        "category": category,
        "recipients_notified": recipients_count if alert_sent else 0
    }
    
    if alert_sent:
        logger.info(f"Alert sent: AQI={aqi_value}, PM2.5={pm25_value}, Category={category}")
    else:
        logger.info(f"No alert sent: AQI={aqi_value} below threshold or no recipients")
    
    return result


@flow(name="mahidol_aqi_pipeline_v2_alert_1")
def mahidol_aqi_alert_flow() -> Dict[str, Any]:
    """
    Mahidol AQI Alert Pipeline
    
    Sends AQI-based email alerts using previously prepared Mahidol AQI data
    and local notification configuration.
    
    Schedule: Manual execution
    Start date: 2025-03-20
    Catchup/backfill: False
    
    For deployment scheduling, use:
        prefect deployment build mahidol_aqi_alert_flow:mahidol_aqi_alert_flow \\
            --name "mahidol-aqi-alert-manual" \\
            --apply
    """
    logger = get_run_logger()
    logger.info("Starting Mahidol AQI Alert Pipeline")
    logger.info(f"Location: {DESCRIPTION}, {CITY}, {STATE}, {COUNTRY}")
    
    # Read input data files
    aqi_data = read_aqi_data(AQI_DATA_PATH)
    recipients = read_email_recipients(EMAIL_RECIPIENTS_PATH)
    config = read_config(CONFIG_PATH)
    
    # Evaluate AQI against threshold
    should_alert, aqi_value, pm25_value, category = evaluate_aqi_alert(
        aqi_data, config
    )
    
    # Send alert if threshold exceeded and recipients exist
    alert_sent = False
    if should_alert and recipients:
        alert_sent = send_email_alert(
            recipients, aqi_value, pm25_value, category, config
        )
    
    # Log and return result
    result = log_alert_result(
        alert_sent, aqi_value, pm25_value, category, len(recipients)
    )
    
    logger.info("Mahidol AQI Alert Pipeline completed")
    
    return result


if __name__ == '__main__':
    mahidol_aqi_alert_flow()