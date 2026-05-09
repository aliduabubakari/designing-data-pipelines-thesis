from prefect import flow, task
import json
import smtplib
from email.mime.text import MIMEText
from email.mime.multipart import MIMEMultipart
import os


@task
def alert_email(
    latitude: float = 13.794606,
    longitude: float = 100.327256,
    description: str = "คณะสิ่งแวดล้อมและทรัพยากรศาสตร์ มหาวิทยาลัยมหิดล",
    country: str = "Thailand",
    state: str = "Nakhon Pathom",
    city: str = "Salaya",
    data_file: str = "/opt/airflow/data/tmp_mahidol.json",
    email_list_file: str = "/opt/airflow/config/pm25_alert_emails.txt",
    config_file: str = "/opt/airflow/config/config.conf"
):
    # Load AQI data
    with open(data_file, "r") as f:
        aqi_data = json.load(f)

    # Load email recipients
    with open(email_list_file, "r") as f:
        recipients = [line.strip() for line in f if line.strip()]

    # Load config (assuming it contains SMTP credentials)
    config = {}
    if os.path.exists(config_file):
        with open(config_file, "r") as f:
            for line in f:
                if "=" in line:
                    key, val = line.strip().split("=", 1)
                    config[key] = val

    smtp_user = config.get("SMTP_USER")
    smtp_password = config.get("SMTP_PASSWORD")

    if not smtp_user or not smtp_password:
        raise ValueError("SMTP credentials not found in config file")

    # Compose alert message
    aqi_value = aqi_data.get("aqi", "N/A")
    subject = f"AQI Alert: {aqi_value} in {city}, {state}, {country}"
    body = (
        f"Location: {description}\n"
        f"Coordinates: {latitude}, {longitude}\n"
        f"AQI: {aqi_value}\n"
        f"Country: {country}\n"
        f"State: {state}\n"
        f"City: {city}\n\n"
        "This is an automated alert from the Mahidol AQI monitoring system."
    )

    # Send email
    msg = MIMEMultipart()
    msg["From"] = smtp_user
    msg["To"] = ", ".join(recipients)
    msg["Subject"] = subject
    msg.attach(MIMEText(body, "plain"))

    with smtplib.SMTP("smtp.gmail.com", 587) as server:
        server.starttls()
        server.login(smtp_user, smtp_password)
        server.sendmail(smtp_user, recipients, msg.as_string())


@flow(name="mahidol_aqi_pipeline_v2_alert_1")
def mahidol_aqi_alert_flow():
    """
    Sends AQI-based email alerts using pre-fetched Mahidol AQI data.
    This flow assumes data has already been prepared externally.
    """
    alert_email()


if __name__ == "__main__":
    # For manual execution; scheduling would be configured via Prefect deployment
    mahidol_aqi_alert_flow()