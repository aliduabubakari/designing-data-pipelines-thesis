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
    aqi_data_path: str = "/opt/airflow/data/tmp_mahidol.json",
    email_list_path: str = "/opt/airflow/config/pm25_alert_emails.txt",
    config_path: str = "/opt/airflow/config/config.conf"
):
    # Load AQI data
    if not os.path.exists(aqi_data_path):
        raise FileNotFoundError(f"AQI data file not found: {aqi_data_path}")
    with open(aqi_data_path, "r") as f:
        aqi_data = json.load(f)

    # Load email recipients
    if not os.path.exists(email_list_path):
        raise FileNotFoundError(f"Email list file not found: {email_list_path}")
    with open(email_list_path, "r") as f:
        recipients = [line.strip() for line in f if line.strip()]

    if not recipients:
        print("No email recipients found. Skipping alert.")
        return

    # Load config (if needed for credentials or thresholds)
    # For this example, we assume credentials are in environment variables
    smtp_user = os.getenv("SMTP_USER")
    smtp_password = os.getenv("SMTP_PASSWORD")
    if not smtp_user or not smtp_password:
        raise ValueError("SMTP credentials not set in environment variables.")

    # Determine alert message (simplified: alert if any AQI > 100)
    aqi_value = aqi_data.get("aqi", 0)
    if aqi_value <= 100:
        print("AQI is acceptable. No alert sent.")
        return

    # Compose email
    subject = f"AQI Alert: {aqi_value} in {city}, {state}, {country}"
    body = (
        f"High AQI detected!\n\n"
        f"Location: {description}\n"
        f"Coordinates: {latitude}, {longitude}\n"
        f"City: {city}, State: {state}, Country: {country}\n"
        f"AQI: {aqi_value}\n\n"
        f"Please take necessary precautions."
    )

    msg = MIMEMultipart()
    msg["From"] = smtp_user
    msg["To"] = ", ".join(recipients)
    msg["Subject"] = subject
    msg.attach(MIMEText(body, "plain"))

    # Send email
    try:
        with smtplib.SMTP("smtp.gmail.com", 587) as server:
            server.starttls()
            server.login(smtp_user, smtp_password)
            server.send_message(msg)
        print(f"Alert email sent to {len(recipients)} recipients.")
    except Exception as e:
        raise RuntimeError(f"Failed to send email: {e}")


@flow(name="mahidol_aqi_pipeline_v2_alert_1")
def mahidol_aqi_alert_flow():
    """
    Sends AQI-based email alerts using precomputed Mahidol AQI data.
    This flow assumes the data file and email list are already prepared.
    """
    alert_email()


if __name__ == "__main__":
    # For manual execution. To schedule, deploy with a cron schedule via Prefect UI/CLI.
    mahidol_aqi_alert_flow()