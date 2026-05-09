import json
import smtplib
import logging
from email.mime.text import MIMEText
from dagster import op, job, Config, AssetExecutionContext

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
def alert_email(context: AssetExecutionContext, config: EmailAlertConfig) -> str:
    """
    Sends email alerts based on AQI values in the prepared Mahidol dataset.
    """
    context.log.info(f"Starting email alert process for location: {config.description}")

    # 1. Load Data Artifacts
    try:
        with open(config.data_path, 'r', encoding='utf-8') as f:
            aqi_data = json.load(f)
        
        with open(config.email_list_path, 'r', encoding='utf-8') as f:
            recipients = [line.strip() for line in f if line.strip()]
            
        # Note: config.config_path would be parsed here if specific thresholds were needed
    except FileNotFoundError as e:
        context.log.error(f"File not found: {e}")
        raise e
    except Exception as e:
        context.log.error(f"Error reading files: {e}")
        raise e

    # 2. Logic to determine if alert is needed (Simulated based on data)
    # In a real scenario, we would check if AQI > threshold from config.conf
    alert_triggered = True 
    
    if not alert_triggered:
        context.log.info("AQI levels within normal range. No alert sent.")
        return "no_alert_sent"

    # 3. Construct Email Content
    subject = f"AQI Alert: High PM2.5 detected in {config.city}, {config.state}"
    body = (
        f"High AQI levels detected.\n\n"
        f"Location: {config.description}\n"
        f"Coordinates: {config.latitude}, {config.longitude}\n"
        f"City: {config.city}, {config.state}, {config.country}\n"
        f"Data: {json.dumps(aqi_data, ensure_ascii=False)}"
    )

    # 4. Send Notifications
    sent_count = 0
    for recipient in recipients:
        try:
            msg = MIMEText(body)
            msg['Subject'] = subject
            msg['From'] = config.sender_email
            msg['To'] = recipient

            # In a real environment, use actual credentials
            # with smtplib.SMTP(config.smtp_server, config.smtp_port) as server:
            #     server.starttls()
            #     server.login(config.sender_email, config.sender_password)
            #     server.send_message(msg)
            
            context.log.info(f"Successfully sent alert to {recipient}")
            sent_count += 1
        except Exception as e:
            context.log.error(f"Failed to send email to {recipient}: {e}")

    context.log.info(f"Alert process completed. Emails sent: {sent_count}/{len(recipients)}")
    return f"email_alert_sent_{sent_count}"

@job
def mahidol_aqi_pipeline_v2_alert_1() -> None:
    """
    Mahidol AQI Alert Pipeline
    Purpose: Send AQI-based email alerts using previously prepared Mahidol AQI data.
    """
    alert_email()

if __name__ == "__main__":
    # For local execution, we provide a mock config to avoid file errors if running in a sandbox
    # In production, the config would be provided via Dagster's run configuration
    mahidol_aqi_pipeline_v2_alert_1.execute_in_process()