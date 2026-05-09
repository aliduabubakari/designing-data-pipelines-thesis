import json
import os
import smtplib
from email.mime.multipart import MIMEMultipart
from email.mime.text import MIMEText
from pathlib import Path

from prefect import flow, task


@task(name="send_aqi_email_alert")
def send_aqi_email_alert(
    aqi_data_path: str = "/opt/airflow/data/tmp_mahidol.json",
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
    Reads prepared Mahidol AQI data and recipient list, checks against thresholds,
    and sends email alerts via Gmail SMTP.
    """
    # 1. Load AQI Data
    aqi_data_path = Path(aqi_data_path)
    if not aqi_data_path.exists():
        raise FileNotFoundError(f"AQI data file not found: {aqi_data_path}")
    with open(aqi_data_path, "r", encoding="utf-8") as f:
        aqi_records = json.load(f)

    # 2. Load Recipient Emails
    email_list_path = Path(email_list_path)
    if not email_list_path.exists():
        raise FileNotFoundError(f"Email list file not found: {email_list_path}")
    with open(email_list_path, "r", encoding="utf-8") as f:
        recipients = [line.strip() for line in f if line.strip()]

    # 3. Load Config (SMTP credentials & thresholds)
    # Note: In production, use Prefect Secrets or environment variables.
    # Assuming a simple key=value format in config.conf
    smtp_host = "smtp.gmail.com"
    smtp_port = 587
    smtp_user = os.environ.get("GMAIL_USER", "your_email@gmail.com")
    smtp_pass = os.environ.get("GMAIL_APP_PASSWORD", "your_app_password")
    pm25_threshold = 50.0  # Default threshold, override via config if needed

    config_path = Path(config_path)
    if config_path.exists():
        with open(config_path, "r", encoding="utf-8") as f:
            for line in f:
                if "=" in line:
                    key, val = line.split("=", 1)
                    key, val = key.strip(), val.strip()
                    if key == "SMTP_USER":
                        smtp_user = val
                    elif key == "SMTP_PASS":
                        smtp_pass = val
                    elif key == "PM25_THRESHOLD":
                        pm25_threshold = float(val)

    # 4. Prepare Alert Logic
    alert_triggered = False
    alert_message_parts = []
    for record in aqi_records:
        pm25_val = record.get("PM25", record.get("pm25", 0.0))
        if pm25_val > pm25_threshold:
            alert_triggered = True
            alert_message_parts.append(
                f"Location: {city}, {state}, {country}\n"
                f"Coords: {latitude}, {longitude}\n"
                f"PM2.5: {pm25_val} µg/m³ (Threshold: {pm25_threshold})\n"
                f"Timestamp: {record.get('timestamp', 'N/A')}\n"
                f"Description: {description}\n"
                f"---"
            )

    if not alert_triggered:
        return

    # 5. Send Email
    subject = f"AQI Alert: PM2.5 Exceeded Threshold in {city}"
    body = "\n".join(alert_message_parts)
    msg = MIMEMultipart()
    msg["From"] = smtp_user
    msg["To"] = ", ".join(recipients)
    msg["Subject"] = subject
    msg.attach(MIMEText(body, "plain"))

    try:
        with smtplib.SMTP(smtp_host, smtp_port) as server:
            server.starttls()
            server.login(smtp_user, smtp_pass)
            server.sendmail(smtp_user, recipients, msg.as_string())
        print(f"Alert email sent successfully to {len(recipients)} recipients.")
    except Exception as e:
        raise RuntimeError(f"Failed to send email alert: {e}")


@flow(name="mahidol_aqi_pipeline_v2_alert_1")
def mahidol_aqi_alert_flow():
    """
    Main flow for Mahidol AQI Alert Pipeline.
    Schedule type: manual
    Deployment Scheduling: To schedule this flow, create a deployment with a cron or interval schedule.
    Example: prefect deployment create --name mahidol_aqi_alert --schedule "0 8 * * *" .
    """
    send_aqi_email_alert()


if __name__ == "__main__":
    mahidol_aqi_alert_flow()