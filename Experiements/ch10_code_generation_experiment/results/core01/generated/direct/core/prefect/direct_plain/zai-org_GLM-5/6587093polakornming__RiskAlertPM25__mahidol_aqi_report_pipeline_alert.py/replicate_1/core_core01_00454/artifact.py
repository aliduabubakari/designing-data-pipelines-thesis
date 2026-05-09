"""
Mahidol AQI Alert Pipeline
Pipeline ID: 6587093polakornming__RiskAlertPM25__mahidol_aqi_report_pipeline_alert.py
Purpose: Send AQI-based email alerts using previously prepared Mahidol AQI data
"""

import json
import smtplib
from email.mime.text import MIMEText
from email.mime.multipart import MIMEMultipart
from pathlib import Path
from typing import List, Dict, Any

from prefect import flow, task, get_run_logger


@task
def read_aqi_data(file_path: str) -> Dict[str, Any]:
    """Read AQI data from JSON file."""
    logger = get_run_logger()
    
    path = Path(file_path)
    if not path.exists():
        logger.warning(f"AQI data file not found: {file_path}")
        return {}
    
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
        recipients = [line.strip() for line in f if line.strip()]
    
    logger.info(f"Loaded {len(recipients)} email recipients")
    return recipients


@task
def read_config(file_path: str) -> Dict[str, str]:
    """Read configuration from config file."""
    logger = get_run_logger()
    
    path = Path(file_path)
    if not path.exists():
        logger.warning(f"Config file not found: {file_path}")
        return {}
    
    config = {}
    with open(path, 'r', encoding='utf-8') as f:
        for line in f:
            line = line.strip()
            if line and '=' in line and not line.startswith('#'):
                key, value = line.split('=', 1)
                config[key.strip()] = value.strip()
    
    logger.info(f"Loaded configuration from {file_path}")
    return config


@task
def send_email_alert(
    aqi_data: Dict[str, Any],
    recipients: List[str],
    config: Dict[str, str],
    latitude: float,
    longitude: float,
    description: str,
    country: str,
    state: str,
    city: str
) -> str:
    """Send AQI alert email to recipients."""
    logger = get_run_logger()
    
    if not recipients:
        logger.warning("No recipients to send email to")
        return "No recipients"
    
    # Extract AQI value from data
    aqi_value = aqi_data.get('aqi', aqi_data.get('pm25_aqi', 'N/A'))
    pm25_value = aqi_data.get('pm25', aqi_data.get('pm25_value', 'N/A'))
    
    # Determine AQI level and health message
    try:
        aqi_num = float(aqi_value) if aqi_value != 'N/A' else 0
    except (ValueError, TypeError):
        aqi_num = 0
    
    if aqi_num <= 50:
        aqi_level = "Good"
        health_message = "Air quality is satisfactory, and air pollution poses little or no risk."
    elif aqi_num <= 100:
        aqi_level = "Moderate"
        health_message = "Air quality is acceptable. However, there may be a risk for some people who are unusually sensitive to air pollution."
    elif aqi_num <= 150:
        aqi_level = "Unhealthy for Sensitive Groups"
        health_message = "Members of sensitive groups may experience health effects. The general public is less likely to be affected."
    elif aqi_num <= 200:
        aqi_level = "Unhealthy"
        health_message = "Some members of the general public may experience health effects; sensitive groups may experience more serious health effects."
    elif aqi_num <= 300:
        aqi_level = "Very Unhealthy"
        health_message = "Health alert: The risk of health effects is increased for everyone."
    else:
        aqi_level = "Hazardous"
        health_message = "Health warning of emergency conditions: everyone is more likely to be affected."
    
    # Email configuration from config or defaults
    smtp_server = config.get('smtp_server', 'smtp.gmail.com')
    smtp_port = int(config.get('smtp_port', 587))
    sender_email = config.get('sender_email', 'noreply@mahidol.ac.th')
    sender_password = config.get('sender_password', '')
    
    # Create email message
    subject = f"AQI Alert - {city}, {state} - AQI: {aqi_value} ({aqi_level})"
    
    body = f"""
    <html>
    <body>
    <h2>Air Quality Index Alert</h2>
    <h3>Location Information</h3>
    <ul>
        <li><strong>Description:</strong> {description}</li>
        <li><strong>Location:</strong> {city}, {state}, {country}</li>
        <li><strong>Coordinates:</strong> {latitude}, {longitude}</li>
    </ul>
    <h3>Air Quality Data</h3>
    <ul>
        <li><strong>AQI Value:</strong> {aqi_value}</li>
        <li><strong>AQI Level:</strong> {aqi_level}</li>
        <li><strong>PM2.5:</strong> {pm25_value} µg/m³</li>
    </ul>
    <h3>Health Message</h3>
    <p>{health_message}</p>
    <hr>
    <p><em>This is an automated alert from Mahidol University AQI Monitoring System.</em></p>
    </body>
    </html>
    """
    
    # Send emails
    sent_count = 0
    for recipient in recipients:
        try:
            msg = MIMEMultipart('alternative')
            msg['From'] = sender_email
            msg['To'] = recipient
            msg['Subject'] = subject
            
            msg.attach(MIMEText(body, 'html'))
            
            with smtplib.SMTP(smtp_server, smtp_port) as server:
                server.starttls()
                if sender_password:
                    server.login(sender_email, sender_password)
                server.sendmail(sender_email, recipient, msg.as_string())
            
            sent_count += 1
            logger.info(f"Email sent to {recipient}")
            
        except Exception as e:
            logger.error(f"Failed to send email to {recipient}: {str(e)}")
    
    result = f"Sent {sent_count}/{len(recipients)} emails"
    logger.info(result)
    return result


@flow(name="mahidol_aqi_pipeline_v2_alert_1")
def mahidol_aqi_alert_flow(
    aqi_data_path: str = "/opt/airflow/data/tmp_mahidol.json",
    recipients_path: str = "/opt/airflow/config/pm25_alert_emails.txt",
    config_path: str = "/opt/airflow/config/config.conf",
    latitude: float = 13.794606,
    longitude: float = 100.327256,
    description: str = "คณะสิ่งแวดล้อมและทรัพยากรศาสตร์ มหาวิทยาลัยมหิดล",
    country: str = "Thailand",
    state: str = "Nakhon Pathom",
    city: str = "Salaya"
) -> str:
    """
    Mahidol AQI Alert Pipeline
    
    Sends AQI-based email alerts using previously prepared Mahidol AQI data
    and local notification configuration.
    
    Note: This pipeline represents the active alerting task only.
    Earlier ETL tasks are commented out in the original pipeline.
    
    Schedule: Manual execution (no automatic scheduling configured)
    Start date: 2025-03-20
    """
    logger = get_run_logger()
    logger.info("Starting Mahidol AQI Alert Pipeline")
    
    # Read input files in parallel
    aqi_data_future = read_aqi_data.submit(aqi_data_path)
    recipients_future = read_email_recipients.submit(recipients_path)
    config_future = read_config.submit(config_path)
    
    # Gather results
    aqi_data = aqi_data_future.result()
    recipients = recipients_future.result()
    config = config_future.result()
    
    # Send email alerts
    result = send_email_alert(
        aqi_data=aqi_data,
        recipients=recipients,
        config=config,
        latitude=latitude,
        longitude=longitude,
        description=description,
        country=country,
        state=state,
        city=city
    )
    
    logger.info(f"Pipeline completed: {result}")
    return result


if __name__ == '__main__':
    # For deployment scheduling (manual trigger), use:
    # prefect deployment build mahidol_aqi_alert_flow:mahidol_aqi_alert_flow -n "manual-trigger" -q default
    # prefect deployment apply mahidol_aqi_alert_flow-deployment.yaml
    # Then trigger manually via: prefect deployment run <deployment-name>
    mahidol_aqi_alert_flow()