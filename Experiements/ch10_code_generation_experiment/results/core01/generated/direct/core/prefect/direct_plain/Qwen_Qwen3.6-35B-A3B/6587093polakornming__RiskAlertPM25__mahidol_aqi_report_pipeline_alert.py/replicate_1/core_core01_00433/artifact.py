import json
import os
import smtplib
import logging
from email.mime.text import MIMEText
from email.mime.multipart import MIMEMultipart
from prefect import flow, task

logger = logging.getLogger(__name__)

@task
def send_aqi_alert(
    data_path: str = "/opt/airflow/data/tmp_mahidol.json",
    email_list_path: str = "/opt/airflow/config/pm25_alert_emails.txt",
    config_path: str = "/opt/airflow/config/config.conf",
    latitude: float = 13.794606,
    longitude: float = 100.327256,
    description: str = "คณะสิ่งแวดล้อมและทรัพยากรศาสตร์ มหาวิทยาลัยมหิดล",
    country: str = "Thailand",
    state: str = "Nakhon Pathom",
    city: str = "Salaya"
):
    """
    Notification mechanism: Sends an email alert based on Mahidol AQI data.
    Reads configuration, recipient list, and AQI dataset to trigger alerts.
    """
    # 1. Load configuration
    config = {}
    if os.path.exists(config_path):
        with open(config_path, "r") as f:
            for line in f:
                line = line.strip()
                if line and not line.startswith("#") and "=" in line:
                    key, value = line.split("=", 1)
                    config[key.strip()] = value.strip()

    # 2. Load recipient list
    recipients = []
    if os.path.exists(email_list_path):
        with open(email_list_path, "r") as f:
            recipients = [line.strip() for line in f if line.strip()]

    # 3. Load AQI data
    aqi_data = {}
    if os.path.exists(data_path):
        with open(data_path, "r") as f:
            aqi_data = json.load(f)

    # 4. Determine alert threshold (default 50 if not specified)
    threshold = float(config.get("AQI_THRESHOLD", "50"))

    # 5. Extract current PM2.5 value (assumes key 'pm25' or 'aqi' in JSON)
    current_aqi = aqi_data.get("pm25", aqi_data.get("aqi", "N/A"))

    # 6. Construct and send email notification
    sender_email = config.get("SMTP_USER", "alerts@example.com")
    sender_password = config.get("SMTP_PASS", "password")
    smtp_host = config.get("SMTP_HOST", "smtp.gmail.com")
    smtp_port = int(config.get("SMTP_PORT", "587"))

    msg = MIMEMultipart()
    msg["From"] = sender_email
    msg["To"] = ", ".join(recipients)
    msg["Subject"] = f"AQI Alert: PM2.5 in {city}, {country}"

    body = (
        f"Location: {description}\n"
        f"Coordinates: {latitude}, {longitude}\n"
        f"City: {city}, State: {state}, Country: {country}\n"
        f"Current PM2.5 AQI: {current_aqi}\n"
        f"Alert Threshold: {threshold}\n"
        f"Please review the data and take appropriate action."
    )
    msg.attach(MIMEText(body, "plain"))

    try:
        with smtplib.SMTP(smtp_host, smtp_port) as server:
            server.starttls()
            server.login(sender_email, sender_password)
            server.sendmail(sender_email, recipients, msg.as_string())
        logger.info("AQI alert email sent successfully.")
    except Exception as e:
        logger.error(f"Failed to send email alert: {e}")
        raise

@flow(name="mahidol_aqi_pipeline_v2_alert_1")
def mahidol_aqi_alert_pipeline():
    """
    Linear batch pipeline for Mahidol AQI email alerts.
    Schedule type: manual. To deploy with scheduling, configure a cron or interval
    schedule in the Prefect UI or via `flow.schedule = ...` before deployment.
    """
    send_aqi_alert()

if __name__ == "__main__":
    mahidol_aqi_alert_pipeline()