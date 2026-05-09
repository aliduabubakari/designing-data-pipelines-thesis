import json
import smtplib
from email.mime.text import MIMEText
from email.mime.multipart import MIMEMultipart
from typing import Dict, Any
from dagster import op, job, Config, field, Out

class AlertConfig(Config):
    aqi_data_path: str = field(default="/opt/airflow/data/tmp_mahidol.json")
    email_list_path: str = field(default="/opt/airflow/config/pm25_alert_emails.txt")
    config_path: str = field(default="/opt/airflow/config/config.conf")
    smtp_server: str = field(default="smtp.gmail.com")
    smtp_port: int = field(default=587)
    smtp_user: str = field(default="your_email@gmail.com")
    smtp_password: str = field(default="your_app_password")
    sender_email: str = field(default="your_email@gmail.com")
    sender_name: str = field(default="Mahidol AQI Alert System")
    latitude: str = field(default="13.794606")
    longitude: str = field(default="100.327256")
    description: str = field(default="คณะส่ิงแวดล้อมและทรัพยากรศาสตร์ มหาวิทยาลัยมหิดล")
    country: str = field(default="Thailand")
    state: str = field(default="Nakhon Pathom")
    city: str = field(default="Salaya")
    pm25_threshold: float = field(default=50.0)

@op(out=Out("email_alert"))
def alert_email(context, config: AlertConfig) -> Dict[str, Any]:
    # Read prepared AQI data
    try:
        with open(config.aqi_data_path, 'r', encoding='utf-8') as f:
            aqi_data = json.load(f)
    except FileNotFoundError:
        context.log.warning(f"AQI data file not found at {config.aqi_data_path}")
        return {"status": "skipped", "reason": "data_file_missing"}
    except json.JSONDecodeError:
        context.log.error("Failed to parse AQI JSON data")
        return {"status": "error", "reason": "invalid_json"}

    # Read email recipients
    try:
        with open(config.email_list_path, 'r', encoding='utf-8') as f:
            recipients = [line.strip() for line in f if line.strip()]
    except FileNotFoundError:
        context.log.warning(f"Email list file not found at {config.email_list_path}")
        return {"status": "skipped", "reason": "email_list_missing"}

    if not recipients:
        context.log.warning("No recipients found in email list")
        return {"status": "skipped", "reason": "no_recipients"}

    # Extract PM2.5 value (assumes dict or list of dicts with 'PM2.5' or 'pm25' key)
    pm25_value = 0.0
    if isinstance(aqi_data, dict):
        pm25_value = aqi_data.get("PM2.5", aqi_data.get("pm25", 0.0))
    elif isinstance(aqi_data, list) and len(aqi_data) > 0:
        pm25_value = aqi_data[0].get("PM2.5", aqi_data[0].get("pm25", 0.0))

    context.log.info(f"Current PM2.5 value: {pm25_value}, Threshold: {config.pm25_threshold}")

    if pm25_value <= config.pm25_threshold:
        context.log.info("PM2.5 levels are within safe limits. No alert sent.")
        return {"status": "no_alert", "pm25": pm25_value}

    # Prepare email content
    subject = f"AQI Alert: PM2.5 Level High in {config.city}, {config.country}"
    body = (
        f"Location: {config.description}\n"
        f"Coordinates: {config.latitude}, {config.longitude}\n"
        f"Region: {config.state}, {config.city}, {config.country}\n"
        f"Current PM2.5: {pm25_value} µg/m³\n"
        f"Threshold: {config.pm25_threshold} µg/m³\n"
        f"Please take necessary precautions."
    )

    msg = MIMEMultipart()
    msg['From'] = f"{config.sender_name} <{config.sender_email}>"
    msg['To'] = ", ".join(recipients)
    msg['Subject'] = subject
    msg.attach(MIMEText(body, 'plain'))

    # Send email via SMTP (notification mechanism)
    try:
        with smtplib.SMTP(config.smtp_server, config.smtp_port) as server:
            server.starttls()
            server.login(config.smtp_user, config.smtp_password)
            server.sendmail(config.sender_email, recipients, msg.as_string())
        context.log.info(f"Alert email sent successfully to {len(recipients)} recipients.")
        return {"status": "sent", "recipients": len(recipients), "pm25": pm25_value}
    except Exception as e:
        context.log.error(f"Failed to send email: {e}")
        return {"status": "error", "reason": str(e)}

@job
def mahidol_aqi_pipeline_v2_alert_1():
    alert_email()

if __name__ == '__main__':
    mahidol_aqi_pipeline_v2_alert_1.execute_in_process()