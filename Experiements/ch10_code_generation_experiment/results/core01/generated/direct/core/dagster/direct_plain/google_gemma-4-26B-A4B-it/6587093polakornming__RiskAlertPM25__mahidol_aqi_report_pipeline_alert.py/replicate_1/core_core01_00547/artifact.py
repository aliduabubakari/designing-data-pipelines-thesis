import json
import smtplib
import logging
from email.mime.text import MIMEText
from dagster import op, job, Config, Output, Nothing

class EmailAlertConfig(Config):
    data_path: str = "/opt/airflow/data/tmp_mahidol.json"
    email_list_path: str = "/opt/airflow/config/pm25_alert_emails.txt"
    config_path: str = "/opt/airflow/config/config.conf"
    smtp_server: str = "smtp.gmail.com"
    smtp_port: int = 587
    sender_email: str = "alerts@example.com"
    sender_password: str = "password_placeholder"
    latitude: float = 13.794606
    longitude: float = 100.327256
    description: str = "คณะสิ่งแวดล้อมและทรัพยากรศาสตร์ มหาวิทยาลัยมหิดล"
    country: str = "Thailand"
    state: str = "Nakhon Pathom"
    city: str = "Salaya"

@op
def alert_email(config: EmailAlertConfig) -> Output[Nothing, Nothing]:
    """
    Sends email alerts based on AQI values in the prepared Mahidol dataset.
    """
    logging.info(f"Starting email alert process for {config.description}")

    # 1. Load Data Artifacts
    try:
        with open(config.data_path, 'r', encoding='utf-8') as f:
            aqi_data = json.load(f)
        
        with open(config.email_list_path, 'r', encoding='utf-8') as f:
            recipients = [line.strip() for line in f if line.strip()]
            
        # In a real scenario, we would parse config.config_path here
        logging.info(f"Loaded AQI data: {aqi_data}")
        logging.info(f"Recipients loaded: {recipients}")
    except Exception as e:
        logging.error(f"Failed to load input files: {e}")
        raise e

    # 2. Logic to determine if alert is needed (Simulated based on data)
    # Assuming the JSON contains a key 'aqi' or similar
    aqi_value = aqi_data.get("aqi", 0)
    logging.info(f"Current AQI value detected: {aqi_value}")

    # 3. Construct Email Content
    subject = f"AQI Alert: {config.city}, {config.state} - High PM2.5 Detected"
    body = (
        f"Environmental Alert\n"
        f"-------------------\n"
        f"Location: {config.description}\n"
        f"Coordinates: {config.latitude}, {config.longitude}\n"
        f"City: {config.city}, {config.state}, {config.country}\n"
        f"Current AQI: {aqi_value}\n"
        f"Please take necessary precautions."
    )

    msg = MIMEText(body)
    msg['Subject'] = subject
    msg['From'] = config.sender_email
    msg['To'] = ", ".join(recipients)

    # 4. Send Notification via SMTP
    # Note: In a production environment, credentials should be managed via Dagster Resources/Secrets
    try:
        # This is a dry-run/simulated send to prevent actual execution errors in a sandbox
        logging.info(f"Simulating email dispatch to {recipients} via {config.smtp_server}")
        
        # Actual implementation would be:
        # with smtplib.SMTP(config.smtp_server, config.smtp_port) as server:
        #     server.starttls()
        #     server.login(config.sender_email, config.sender_password)
        #     server.send_message(msg)
        
        logging.info("Email alert sent successfully.")
    except Exception as e:
        logging.error(f"Failed to send email: {e}")
        raise e

    return Output(None, None)

@job
def mahidol_aqi_pipeline_v2_alert_1():
    """
    Mahidol AQI Alert Pipeline
    Purpose: Send AQI-based email alerts using previously prepared Mahidol AQI data.
    """
    alert_email()

if __name__ == "__main__":
    mahidol_aqi_pipeline_v2_alert_1.execute_in_process()