import json
import smtplib
from email.mime.text import MIMEText
from configparser import ConfigParser
from typing import List

from dagster import op, job


@op
def alert_email():
    # Load AQI data
    with open("/opt/airflow/data/tmp_mahidol.json", "r") as f:
        aqi_data = json.load(f)

    # Load email recipients
    with open("/opt/airflow/config/pm25_alert_emails.txt", "r") as f:
        recipients = [line.strip() for line in f if line.strip()]

    # Load config
    config = ConfigParser()
    config.read("/opt/airflow/config/config.conf")

    # Assume email credentials are in config under [email] section
    smtp_user = config.get("email", "smtp_user", fallback="user@gmail.com")
    smtp_password = config.get("email", "smtp_password", fallback="password")

    # Static location info from parameters
    location_info = {
        "LATITUDE": "13.794606",
        "LONGITUDE": "100.327256",
        "DESCRIPTION": "คณะสิ่งแวดล้อมและทรัพยากรศาสตร์ มหาวิทยาลัยมหิดล",
        "COUNTRY": "Thailand",
        "STATE": "Nakhon Pathom",
        "CITY": "Salaya",
    }

    # Compose message
    aqi_value = aqi_data.get("aqi", "N/A")
    subject = f"AQI Alert: {aqi_value} in {location_info['CITY']}"
    body = (
        f"Current AQI: {aqi_value}\n\n"
        + "\n".join(f"{k}: {v}" for k, v in location_info.items())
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