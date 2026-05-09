from dagster import job, op
import json
import smtplib
from email.mime.text import MIMEText
from configparser import ConfigParser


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

    # Assume email credentials are in config under [email]
    smtp_user = config.get("email", "smtp_user", fallback="user@example.com")
    smtp_password = config.get("email", "smtp_password", fallback="password")

    # Static location info as per parameters
    location_info = {
        "LATITUDE": "13.794606",
        "LONGITUDE": "100.327256",
        "DESCRIPTION": "คณะสิ่งแวดล้อมและทรัพยากรศาสตร์ มหาวิทยาลัยมหิดล",
        "COUNTRY": "Thailand",
        "STATE": "Nakhon Pathom",
        "CITY": "Salaya",
    }

    # Simple alert logic: send if any AQI value exceeds threshold (assume threshold=50 if not in config)
    threshold = config.getint("alert", "pm25_threshold", fallback=50)
    aqi_values = [entry.get("aqi") for entry in aqi_data if "aqi" in entry]
    if not aqi_values:
        return  # No data to alert on

    max_aqi = max(aqi_values)
    if max_aqi <= threshold:
        return  # No alert needed

    # Compose email
    subject = f"AQI Alert: {max_aqi} in {location_info['CITY']}"
    body = (
        f"PM2.5 AQI level is {max_aqi} at {location_info['DESCRIPTION']} "
        f"({location_info['CITY']}, {location_info['STATE']}, {location_info['COUNTRY']}).\n"
        f"Threshold: {threshold}\n"
        f"Data: {aqi_data}"
    )

    msg = MIMEText(body)
    msg["Subject"] = subject
    msg["From"] = smtp_user
    msg["To"] = ", ".join(recipients)

    # Send email via Gmail SMTP
    with smtplib.SMTP("smtp.gmail.com", 587) as server:
        server.starttls()
        server.login(smtp_user, smtp_password)
        server.sendmail(smtp_user, recipients, msg.as_string())


@job
def mahidol_aqi_pipeline_v2_alert_1():
    alert_email()


if __name__ == "__main__":
    mahidol_aqi_pipeline_v2_alert_1.execute_in_process()