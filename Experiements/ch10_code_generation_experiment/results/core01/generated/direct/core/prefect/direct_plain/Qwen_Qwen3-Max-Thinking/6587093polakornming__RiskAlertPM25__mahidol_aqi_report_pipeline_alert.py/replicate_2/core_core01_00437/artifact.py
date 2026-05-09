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
    if not os.path.exists(email_list_file):
        raise FileNotFoundError(f"Email list file not found: {email_list_file}")
    with open(email_list_file, "r") as f:
        recipients = [line.strip() for line in f if line.strip()]

    if not recipients:
        print("No email recipients found. Skipping alert.")
        return

    # Load config (minimal parsing; assumes [email] section with user/pass)
    email_user = None
    email_password = None
    if os.path.exists(config_file):
        import configparser
        config = configparser.ConfigParser()
        config.read(config_file)
        if "email" in config:
            email_user = config["email"].get("user")
            email_password = config["email"].get("password")

    # If credentials not in config, fall back to env vars
    if not email_user:
        email_user = os.getenv("ALERT_EMAIL_USER")
    if not email_password:
        email_password = os.getenv("ALERT_EMAIL_PASSWORD")

    if not email_user or not email_password:
        raise ValueError("Email credentials not found in config or environment variables.")

    # Extract AQI value (assumes structure like {"aqi": 150, ...})
    aqi_value = aqi_data.get("aqi")
    if aqi_value is None:
        raise ValueError("AQI value not found in data file.")

    # Compose message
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

    msg = MIMEMultipart()
    msg["From"] = email_user
    msg["To"] = ", ".join(recipients)
    msg["Subject"] = subject
    msg.attach(MIMEText(body, "plain"))

    # Send email
    try:
        with smtplib.SMTP("smtp.gmail.com", 587) as server:
            server.starttls()
            server.login(email_user, email_password)
            server.send_message(msg)
        print(f"Alert email sent to {len(recipients)} recipient(s).")
    except Exception as e:
        print(f"Failed to send email: {e}")
        raise


@flow(name="mahidol_aqi_pipeline_v2_alert_1")
def mahidol_aqi_alert_flow():
    alert_email.submit()


if __name__ == "__main__":
    # For manual execution (as per operational context: schedule type = manual)
    mahidol_aqi_alert_flow()

# Note: For scheduled runs, deploy this flow with a schedule via Prefect Orion API or CLI,
# e.g., `prefect deployment build ... --schedule "interval 3600"` for hourly runs.