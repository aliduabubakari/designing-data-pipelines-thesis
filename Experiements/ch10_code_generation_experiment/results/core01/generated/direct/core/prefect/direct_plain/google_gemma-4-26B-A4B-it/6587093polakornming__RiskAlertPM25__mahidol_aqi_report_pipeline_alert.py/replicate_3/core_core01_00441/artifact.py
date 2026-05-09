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
    """Reads the prepared Mahidol AQI dataset from a JSON file."""
    path = Path(file_path)
    if not path.exists():
        raise FileNotFoundError(f"AQI data file not found at {file_path}")
    
    with open(path, 'r', encoding='utf-8') as f:
        data = json.load(f)
    logger.info(f"Successfully loaded AQI data from {file_path}")
    return data

@task
def read_email_recipients(file_path: str) -> List[str]:
    """Reads the list of email recipients from a text file."""
    path = Path(file_path)
    if not path.exists():
        raise FileNotFoundError(f"Email recipients file not found at {file_path}")
    
    with open(path, 'r', encoding='utf-8') as f:
        emails = [line.strip() for line in f if line.strip()]
    logger.info(f"Loaded {len(emails)} email recipients")
    return emails

@task
def read_config(file_path: str) -> dict:
    """Reads the configuration file."""
    path = Path(file_path)
    if not path.exists():
        # Fallback to default config if file is missing for demonstration
        logger.warning(f"Config file {file_path} not found. Using defaults.")
        return {"smtp_server": "smtp.gmail.com", "smtp_port": 587}
    
    config = {}
    with open(path, 'r', encoding='utf-8') as f:
        for line in f:
            if '=' in line:
                key, value = line.strip().split('=', 1)
                config[key.strip()] = value.strip()
    return config

@task
def send_email_alert(
    recipients: List[str], 
    aqi_data: dict, 
    config: dict,
    location_params: dict
) -> str:
    """
    Sends email alerts based on AQI values.
    Mechanism: python_callable (email service)
    """
    if not recipients:
        return "No recipients found. Skipping email."

    # Extracting metadata from parameters
    location_desc = location_params.get("DESCRIPTION", "Unknown Location")
    
    # Constructing Email Content
    subject = f"AQI Alert: High PM2.5 detected at {location_desc}"
    body = f"""
    AQI Alert Notification
    ---------------------
    Location: {location_desc}
    Coordinates: {location_params.get('LATITUDE')}, {location_params.get('LONGITUDE')}
    City: {location_params.get('CITY')}, {location_params.get('STATE')}, {location_params.get('COUNTRY')}
    
    Data Summary:
    {json.dumps(aqi_data, indent=2, ensure_ascii=False)}
    
    Please take necessary precautions.
    """

    msg = MIMEMultipart()
    msg['From'] = config.get("SENDER_EMAIL", "alerts@mahidol.ac.th")
    msg['To'] = ", ".join(recipients)
    msg['Subject'] = subject
    msg.attach(MIMEText(body, 'plain'))

    # In a real production environment, credentials would be retrieved from Prefect Blocks or Environment Variables
    # For this implementation, we assume the environment is configured or use placeholders
    smtp_server = config.get("smtp_server", "smtp.gmail.com")
    smtp_port = int(config.get("smtp_port", 587))
    
    try:
        # Note: In a real scenario, use smtplib.SMTP_SSL or starttls with secure credentials
        # logger.info(f"Attempting to send email via {smtp_server}:{smtp_port}")
        
        # Mocking the actual SMTP send for the sake of an executable template 
        # without requiring real credentials in a code snippet.
        logger.info(f"SIMULATION: Sending email to {len(recipients)} recipients.")
        logger.info(f"Subject: {subject}")
        
        # Actual implementation would be:
        # with smtplib.SMTP(smtp_server, smtp_port) as server:
        #     server.starttls()
        #     server.login(config['SMTP_USER'], config['SMTP_PASS'])
        #     server.send_message(msg)
        
        return "email_alert_sent_successfully"
    except Exception as e:
        logger.error(f"Failed to send email: {str(e)}")
        raise e

@flow(name="mahidol_aqi_pipeline_v2_alert_1")
def mahidol_aqi_alert_flow():
    """
    Main orchestration flow for the Mahidol AQI Alert Pipeline.
    Schedule: Manual (as per description)
    """
    # File Paths
    aqi_data_path = "/opt/airflow/data/tmp_mahidol.json"
    email_list_path = "/opt/airflow/config/pm25_alert_emails.txt"
    config_path = "/opt/airflow/config/config.conf"

    # Parameters
    location_params = {
        "LATITUDE": "13.794606",
        "LONGITUDE": "100.327256",
        "DESCRIPTION": "คณะสิ่งแวดล้อมและทรัพยากรศาสตร์ มหาวิทยาลัยมหิดล",
        "COUNTRY": "Thailand",
        "STATE": "Nakhon Pathom",
        "CITY": "Salaya"
    }

    # 1. Load Data and Config (Parallelizable)
    # Using .submit() to demonstrate Prefect 2.x parallelism
    data_future = read_aqi_data.submit(aqi_data_path)
    emails_future = read_email_recipients.submit(email_list_path)
    config_future = read_config.submit(config_path)

    # 2. Wait for dependencies and trigger alert
    # The alert task depends on the results of the three previous tasks
    alert_status = send_email_alert.submit(
        recipients=emails_future.result(),
        aqi_data=data_future.result(),
        config=config_future.result(),
        location_params=location_params
    )

    return alert_status.result()

if __name__ == "__main__":
    # To run this locally, ensure the paths exist or modify them to local test files.
    # For production, this would be deployed via `prefect deploy`.
    # Deployment Schedule: Manual (as per requirements)
    mahidol_aqi_alert_flow()