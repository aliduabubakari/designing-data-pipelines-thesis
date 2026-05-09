import json
import smtplib
import logging
from email.mime.text import MIMEText
from email.mime.multipart import MIMEMultipart
from pathlib import Path
from typing import List

from prefect import flow, task

# Configure logging
logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)

@task
def read_aqi_data(file_path: str) -> dict:
    """Reads the prepared Mahidol AQI JSON data."""
    path = Path(file_path)
    if not path.exists():
        raise FileNotFoundError(f"AQI data file not found at {file_path}")
    with open(path, 'r', encoding='utf-8') as f:
        return json.load(f)

@task
def read_email_recipients(file_path: str) -> List[str]:
    """Reads the list of email recipients from a text file."""
    path = Path(file_path)
    if not path.exists():
        raise FileNotFoundError(f"Recipient file not found at {file_path}")
    with open(path, 'r', encoding='utf-8') as f:
        # Filter out empty lines and strip whitespace
        return [line.strip() for line in f if line.strip()]

@task
def read_config(file_path: str) -> dict:
    """Reads the configuration file."""
    path = Path(file_path)
    if not path.exists():
        raise FileNotFoundError(f"Config file not found at {file_path}")
    # Assuming a simple key=value format for config.conf
    config = {}
    with open(path, 'r', encoding='utf-8') as f:
        for line in f:
            if '=' in line:
                k, v = line.split('=', 1)
                config[k.strip()] = v.strip()
    return config

@task
def send_email_alert(
    aqi_data: dict, 
    recipients: List[str], 
    config: dict,
    location_params: dict
) -> str:
    """
    Sends email alerts based on AQI values.
    Mechanism: python_callable (SMTP)
    """
    if not recipients:
        return "No recipients found. Skipping email."

    # Extract SMTP settings from config or use defaults
    smtp_server = config.get("SMTP_SERVER", "smtp.gmail.com")
    smtp_port = int(config.get("SMTP_PORT", 587))
    smtp_user = config.get("SMTP_USER", "placeholder@gmail.com")
    smtp_pass = config.get("SMTP_PASS", "placeholder_password")

    # Prepare Email Content
    subject = f"AQI Alert: {location_params['DESCRIPTION']}"
    
    # Construct body using AQI data and location metadata
    body = f"""
    AQI Alert Notification
    ----------------------
    Location: {location_params['DESCRIPTION']}
    Coordinates: {location_params['LATITUDE']}, {location_params['LONGITUDE']}
    City: {location_params['CITY']}, {location_params['STATE']}, {location_params['COUNTRY']}
    
    Current AQI Data:
    {json.dumps(aqi_data, indent=2, ensure_ascii=False)}
    
    Please take necessary precautions.
    """

    msg = MIMEMultipart()
    msg['From'] = smtp_user
    msg['To'] = ", ".join(recipients)
    msg['Subject'] = subject
    msg.attach(MIMEText(body, 'plain', 'utf-8'))

    try:
        # In a real production environment, use Prefect Secrets for credentials
        with smtplib.SMTP(smtp_server, smtp_port) as server:
            server.starttls()
            server.login(smtp_user, smtp_pass)
            server.send_message(msg)
        
        logger.info(f"Successfully sent alert to {len(recipients)} recipients.")
        return "email_alert_sent"
    except Exception as e:
        logger.error(f"Failed to send email: {str(e)}")
        raise e

@flow(name="mahidol_aqi_pipeline_v2_alert_1")
def mahidol_aqi_alert_flow():
    """
    Orchestrates the Mahidol AQI Alert Pipeline.
    Note: This flow is intended for manual execution or scheduled via Prefect Deployment.
    """
    # File Paths
    aqi_data_path = "/opt/airflow/data/tmp_mahidol.json"
    recipients_path = "/opt/airflow/config/pm25_alert_emails.txt"
    config_path = "/opt/airflow/config/config.conf"

    # Location Parameters
    location_params = {
        "LATITUDE": "13.794606",
        "LONGITUDE": "100.327256",
        "DESCRIPTION": "คณะสิ่งแวดล้อมและทรัพยากรศาสตร์ มหาวิทยาลัยมหิดล",
        "COUNTRY": "Thailand",
        "STATE": "Nakhon Pathom",
        "CITY": "Salaya"
    }

    # 1. Load Data and Config (Parallelizable)
    # Using .submit() to demonstrate parallelism for I/O tasks
    data_future = read_aqi_data.submit(aqi_data_path)
    recipients_future = read_email_recipients.submit(recipients_path)
    config_future = read_config.submit(config_path)

    # 2. Wait for all inputs to be ready
    aqi_data = data_future.result()
    recipients = recipients_future.result()
    config = config_future.result()

    # 3. Execute Alerting Task
    alert_status = send_email_alert(
        aqi_data=aqi_data,
        recipients=recipients,
        config=config,
        location_params=location_params
    )

    return alert_status

if __name__ == "__main__":
    # To schedule this, one would create a deployment:
    # prefect deployment build mahidol_aqi_alert_flow:mahidol_aqi_alert_flow -n alert-deployment
    mahidol_aqi_alert_flow()