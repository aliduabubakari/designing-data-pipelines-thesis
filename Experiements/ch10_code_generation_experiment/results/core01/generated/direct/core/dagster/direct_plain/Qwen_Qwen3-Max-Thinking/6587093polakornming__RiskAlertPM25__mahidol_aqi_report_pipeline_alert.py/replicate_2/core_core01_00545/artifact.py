import json
import smtplib
from email.mime.text import MIMEText
from pathlib import Path
from configparser import ConfigParser

from dagster import op, job


@op
def alert_email():
    # Load AQI data
    aqi_data_path = Path("/opt/airflow/data/tmp_mahidol.json")
    with open(aqi_data_path, "r") as f:
        aqi_data = json.load(f)

    # Load email recipients
    emails_path = Path("/opt/airflow/config/pm25_alert_emails.txt")
    with open(emails_path, "r") as f:
        recipients = [line.strip() for line in f if line.strip()]

    # Load config
    config_path = Path("/opt/airflow/config/config.conf")
    config = ConfigParser()
    config.read(config_path)

    # Assume alert threshold and email credentials are in config
    # If not present, use safe defaults or raise informative error
    alert_threshold = int(config.get("alert", "pm25_threshold", fallback="35"))
    smtp_user = config.get("email", "smtp_user", fallback="")
    smtp_password = config.get("email", "smtp_password", fallback="")

    # Determine if alert should be sent
    # Assume aqi_data contains a "pm25" key with current value
    current_pm25 = aqi_data.get("pm25")
    if current_pm25 is None:
        raise ValueError("PM2.5 value not found in AQI data")

    if current_pm25 <= alert_threshold:
        return  # No alert needed

    # Compose message
    location_info = (
        "คณะสิ่งแวดล้อมและทรัพยากรศาสตร์ มหาวิทยาลัยมหิดล\n"
        "Lat: 13.794606, Lon: 100.327256\n"
        "Country: Thailand, State: Nakhon Pathom, City: Salaya"
    )
    subject = f"PM2.5 Alert: {current_pm25} µg/m³"
    body = (
        f"PM2.5 level is currently {current_pm25} µg/m³, "
        f"which exceeds the threshold of {alert_threshold} µg/m³.\n\n"
        f"Location:\n{location_info}"
    )

    msg = MIMEText(body)
    msg["Subject"] = subject
    msg["From"] = smtp_user
    msg["To"] = ", ".join(recipients)

    # Send email
    with smtplib.SMTP("smtp.gmail.com", 587) as server:
        server.starttls()
        server.login(smtp_user, smtp_password)
        server.sendmail(smtp_user, recipients, msg.as_string())


@job
def mahidol_aqi_pipeline_v2_alert_1():
    alert_email()


if __name__ == "__main__":
    mahidol_aqi_pipeline_v2_alert_1.execute_in_process()