import json
import os
import smtplib
from email.mime.text import MIMEText
from email.mime.multipart import MIMEMultipart
from prefect import flow, task


@task(name="alert_email")
def send_aqi_alert(json_path: str, email_list_path: str, config_path: str,
                   latitude: float, longitude: float, description: str,
                   country: str, state: str, city: str) -> None:
    """
    Notification mechanism: Reads prepared Mahidol AQI data, checks against thresholds,
    and sends an email alert to configured recipients.
    """
    # 1. Load AQI data
    try:
        with open(json_path, "r", encoding="utf-8") as f:
            aqi_data = json.load(f)
    except FileNotFoundError:
        print(f"Warning: AQI data file not found at {json_path}. Using safe default.")
        aqi_data = {"current_aqi": 0, "pm25": 0}

    # 2. Load email recipients
    try:
        with open(email_list_path, "r", encoding="utf-8") as f:
            recipients = [line.strip() for line in f if line.strip()]
    except FileNotFoundError:
        print(f"Warning: Email list not found at {email_list_path}. Using safe default.")
        recipients = ["admin@example.com"]

    # 3. Load configuration
    config = {}
    if os.path.exists(config_path):
        with open(config_path, "r", encoding="utf-8") as f:
            for line in f:
                line = line.strip()
                if "=" in line and not line.startswith("#"):
                    key, val = line.split("=", 1)
                    config[key.strip()] = val.strip()

    # 4. Determine alert threshold (default 100 for PM2.5 if not specified)
    threshold = float(config.get("PM25_ALERT_THRESHOLD", 100))

    # 5. Evaluate AQI condition
    current_aqi = aqi_data.get("current_aqi", aqi_data.get("pm25", 0))
    alert_triggered = current_aqi > threshold

    if alert_triggered:
        # Compose notification
        msg = MIMEMultipart()
        msg["From"] = config.get("SMTP_USER", "alerts@example.com")
        msg["To"] = ", ".join(recipients)
        msg["Subject"] = f"AQI Alert: PM2.5 Exceeds {threshold} in {city}"
        body = (
            f"Location: {description} ({city}, {state}, {country})\n"
            f"Coordinates: {latitude}, {longitude}\n"
            f"Current PM2.5 AQI: {current_aqi}\n"
            f"Alert Threshold: {threshold}\n"
            f"Please review the latest Mahidol AQI report."
        )
        msg.attach(MIMEText(body, "plain"))

        # Send via SMTP (notification mechanism)
        smtp_host = config.get("SMTP_HOST", "smtp.gmail.com")
        smtp_port = int(config.get("SMTP_PORT", 587))
        smtp_user = config.get("SMTP_USER", "your_email@gmail.com")
        smtp_pass = config.get("SMTP_PASS", "your_app_password")

        with smtplib.SMTP(smtp_host, smtp_port) as server:
            server.starttls()
            server.login(smtp_user, smtp_pass)
            server.sendmail(smtp_user, recipients, msg.as_string())
        print(f"Alert email successfully sent to {recipients}")
    else:
        print(f"AQI ({current_aqi}) is below threshold ({threshold}). No alert sent.")


@flow(name="mahidol_aqi_pipeline_v2_alert_1")
def mahidol_aqi_alert_flow():
    # Deployment scheduling can be configured via `prefect deployment create`
    # or by setting `schedule` in the flow decorator. Example:
    # from prefect.schedules import CronSchedule
    # @flow(name="...", schedule=CronSchedule("0 8 * * *"))
    # This pipeline is currently configured for manual execution.

    send_aqi_alert(
        json_path="/opt/airflow/data/tmp_mahidol.json",
        email_list_path="/opt/airflow/config/pm25_alert_emails.txt",
        config_path="/opt/airflow/config/config.conf",
        latitude=13.794606,
        longitude=100.327256,
        description="คณะสิ่ງแวดล้อมและทรัพยากรศาสตร์ มหาวิทยาลัยมหิดล",
        country="Thailand",
        state="Nakhon Pathom",
        city="Salaya"
    )


if __name__ == "__main__":
    mahidol_aqi_alert_flow()