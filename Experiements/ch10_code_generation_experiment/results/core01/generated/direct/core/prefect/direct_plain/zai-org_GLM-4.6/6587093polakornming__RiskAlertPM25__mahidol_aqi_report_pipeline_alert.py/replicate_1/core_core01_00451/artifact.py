import json
import smtplib
from email.mime.text import MIMEText
from email.mime.multipart import MIMEMultipart
from pathlib import Path
from prefect import flow, task


@task
def alert_email(
    latitude: float,
    longitude: float,
    description: str,
    country: str,
    state: str,
    city: str,
    data_file_path: str = "/opt/airflow/data/tmp_mahidol.json",
    emails_file_path: str = "/opt/airflow/config/pm25_alert_emails.txt",
    config_file_path: str = "/opt/airflow/config/config.conf",
) -> str:
    """Send email alerts based on AQI values in the prepared Mahidol dataset."""
    # Load AQI data
    try:
        with open(data_file_path, "r", encoding="utf-8") as f:
            aqi_data = json.load(f)
    except FileNotFoundError:
        raise FileNotFoundError(f"AQI data file not found: {data_file_path}")

    # Load email recipients
    try:
        with open(emails_file_path, "r", encoding="utf-8") as f:
            email_recipients = [line.strip() for line in f if line.strip()]
    except FileNotFoundError:
        raise FileNotFoundError(f"Email recipients file not found: {emails_file_path}")

    # Load configuration (assuming simple key=value format)
    config = {}
    try:
        with open(config_file_path, "r", encoding="utf-8") as f:
            for line in f:
                if "=" in line:
                    key, value = line.strip().split("=", 1)
                    config[key.strip()] = value.strip()
    except FileNotFoundError:
        raise FileNotFoundError(f"Config file not found: {config_file_path}")

    # Extract email credentials from config
    smtp_server = config.get("smtp_server", "smtp.gmail.com")
    smtp_port = int(config.get("smtp_port", "587"))
    sender_email = config.get("sender_email")
    sender_password = config.get("sender_password")

    if not sender_email or not sender_password:
        raise ValueError("Email credentials not found in config file")

    # Default alert threshold for PM2.5 (in µg/m³)
    alert_threshold = float(config.get("pm25_alert_threshold", "35.0"))

    # Check if AQI data exceeds threshold
    pm25_value = aqi_data.get("pm25")
    if pm25_value is None:
        raise ValueError("PM2.5 value not found in AQI data")

    alert_status = "email_alert"
    if pm25_value > alert_threshold:
        # Create email content
        subject = f"Air Quality Alert - {city}, {state}"
        body = f"""
        Air Quality Alert for {description}

        Location: {city}, {state}, {country}
        Coordinates: {latitude}, {longitude}
        
        Current PM2.5 Level: {pm25_value} µg/m³
        Alert Threshold: {alert_threshold} µg/m³
        
        This is an automated alert from the Mahidol AQI monitoring system.
        """

        msg = MIMEMultipart()
        msg["From"] = sender_email
        msg["To"] = ", ".join(email_recipients)
        msg["Subject"] = subject
        msg.attach(MIMEText(body, "plain"))

        # Send email
        try:
            with smtplib.SMTP(smtp_server, smtp_port) as server:
                server.starttls()
                server.login(sender_email, sender_password)
                server.send_message(msg)
            alert_status = f"email_alert_sent_to_{len(email_recipients)}_recipients"
        except Exception as e:
            raise RuntimeError(f"Failed to send email alert: {str(e)}")
    else:
        alert_status = "no_alert_pm25_below_threshold"

    return alert_status


@flow
def mahidol_aqi_pipeline_v2_alert_1() -> str:
    """Mahidol AQI Alert Pipeline - Send email alerts based on AQI values."""
    # Fixed parameters from the pipeline description
    latitude = 13.794606
    longitude = 100.327256
    description = "คณะสิ่งแวดล้อมและทรัพยากรศาสตร์ มหาวิทยาลัยมหิดล"
    country = "Thailand"
    state = "Nakhon Pathom"
    city = "Salaya"

    # Execute the alert email task
    result = alert_email.submit(
        latitude=latitude,
        longitude=longitude,
        description=description,
        country=country,
        state=state,
        city=city,
    )

    return result.result()


if __name__ == "__main__":
    # For manual execution as specified in the pipeline
    # Note: For scheduled execution, configure deployment with appropriate schedule
    mahidol_aqi_pipeline_v2_alert_1()