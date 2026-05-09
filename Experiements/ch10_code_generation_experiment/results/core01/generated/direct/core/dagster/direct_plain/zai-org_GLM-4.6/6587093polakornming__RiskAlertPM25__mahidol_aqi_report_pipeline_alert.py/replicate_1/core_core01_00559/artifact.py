import json
import smtplib
from email.mime.text import MIMEText
from email.mime.multipart import MIMEMultipart
from pathlib import Path
from dagster import op, job, In, Out


@op(
    out=Out(str),
    required_resource_keys={"config"},
)
def send_aqi_alert_email(context) -> str:
    """
    Send email alerts based on AQI values in the prepared Mahidol dataset.
    Reads AQI data, email recipients, and configuration from local files.
    """
    # File paths from the original pipeline
    data_file = Path("/opt/airflow/data/tmp_mahidol.json")
    emails_file = Path("/opt/airflow/config/pm25_alert_emails.txt")
    config_file = Path("/opt/airflow/config/config.conf")

    # Parameters from the original pipeline
    params = {
        "LATITUDE": 13.794606,
        "LONGITUDE": 100.327256,
        "DESCRIPTION": "คณะสิ่งแวดล้อมและทรัพยากรศาสตร์ มหาวิทยาลัยมหิดล",
        "COUNTRY": "Thailand",
        "STATE": "Nakhon Pathom",
        "CITY": "Salaya",
    }

    # Load AQI data
    try:
        with open(data_file, "r", encoding="utf-8") as f:
            aqi_data = json.load(f)
    except FileNotFoundError:
        context.log.error(f"AQI data file not found: {data_file}")
        raise

    # Load email recipients
    try:
        with open(emails_file, "r", encoding="utf-8") as f:
            recipients = [line.strip() for line in f if line.strip()]
    except FileNotFoundError:
        context.log.error(f"Email recipients file not found: {emails_file}")
        raise

    # Load configuration (assuming simple key=value format)
    config = {}
    try:
        with open(config_file, "r", encoding="utf-8") as f:
            for line in f:
                if "=" in line:
                    key, value = line.strip().split("=", 1)
                    config[key.strip()] = value.strip()
    except FileNotFoundError:
        context.log.warning(f"Config file not found: {config_file}, using defaults")
        config = {
            "smtp_server": "smtp.gmail.com",
            "smtp_port": "587",
            "smtp_user": "",
            "smtp_password": "",
        }

    # Extract AQI value (assuming structure)
    aqi_value = aqi_data.get("aqi", 0)
    pm25_value = aqi_data.get("pm25", 0)

    # Determine alert level
    if aqi_value >= 201:
        alert_level = "Very Unhealthy"
    elif aqi_value >= 151:
        alert_level = "Unhealthy"
    elif aqi_value >= 101:
        alert_level = "Unhealthy for Sensitive Groups"
    elif aqi_value >= 51:
        alert_level = "Moderate"
    else:
        alert_level = "Good"

    # Compose email
    subject = f"AQI Alert: {alert_level} - {params['CITY']}, {params['STATE']}"
    body = f"""
    Air Quality Alert for {params['DESCRIPTION']}
    
    Location: {params['CITY']}, {params['STATE']}, {params['COUNTRY']}
    Coordinates: {params['LATITUDE']}, {params['LONGITUDE']}
    
    Current Air Quality:
    - AQI: {aqi_value}
    - PM2.5: {pm25_value} μg/m³
    - Level: {alert_level}
    
    This is an automated alert from the Mahidol AQI monitoring system.
    """

    # Send email
    smtp_server = config.get("smtp_server", "smtp.gmail.com")
    smtp_port = int(config.get("smtp_port", "587"))
    smtp_user = config.get("smtp_user")
    smtp_password = config.get("smtp_password")

    if not smtp_user or not smtp_password:
        context.log.error("SMTP credentials not configured")
        raise ValueError("SMTP credentials are required")

    try:
        msg = MIMEMultipart()
        msg["From"] = smtp_user
        msg["To"] = ", ".join(recipients)
        msg["Subject"] = subject
        msg.attach(MIMEText(body, "plain", "utf-8"))

        with smtplib.SMTP(smtp_server, smtp_port) as server:
            server.starttls()
            server.login(smtp_user, smtp_password)
            server.send_message(msg)

        context.log.info(f"Alert email sent to {len(recipients)} recipients")
        return "email_alert_sent"

    except Exception as e:
        context.log.error(f"Failed to send email: {str(e)}")
        raise


@job(resource_defs={"config": {}})
def mahidol_aqi_pipeline_v2_alert_1():
    """
    Mahidol AQI Alert Pipeline - Sends email alerts based on AQI values.
    """
    send_aqi_alert_email()


if __name__ == "__main__":
    mahidol_aqi_pipeline_v2_alert_1.execute_in_process()