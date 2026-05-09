import json
import smtplib
from email.mime.text import MIMEText

from prefect import flow, task, get_run_logger


@task
def send_alert_email(latitude, longitude, description, country, state, city):
    logger = get_run_logger()
    # File paths
    aqi_data_path = "/opt/airflow/data/tmp_mahidol.json"
    recipients_path = "/opt/airflow/config/pm25_alert_emails.txt"
    config_path = "/opt/airflow/config/config.conf"

    # Load configuration
    config = {}
    try:
        with open(config_path, "r") as f:
            for line in f:
                line = line.strip()
                if not line or line.startswith("#"):
                    continue
                if "=" in line:
                    key, value = line.split("=", 1)
                    config[key.strip()] = value.strip()
    except FileNotFoundError:
        logger.error(f"Configuration file not found: {config_path}")
        raise

    # Load recipients
    recipients = []
    try:
        with open(recipients_path, "r") as f:
            for line in f:
                email = line.strip()
                if email and not email.startswith("#"):
                    recipients.append(email)
    except FileNotFoundError:
        logger.error(f"Recipients file not found: {recipients_path}")
        raise

    if not recipients:
        logger.warning("No recipients specified; cannot send alert.")
        return {"status": "no_recipients"}

    # Load AQI data
    try:
        with open(aqi_data_path, "r") as f:
            aqi_data = json.load(f)
    except FileNotFoundError:
        logger.error(f"AQI data file not found: {aqi_data_path}")
        raise
    except json.JSONDecodeError as e:
        logger.error(f"Invalid JSON in AQI data: {e}")
        raise

    # Extract AQI value
    aqi_value = None
    if isinstance(aqi_data, list):
        if not aqi_data:
            raise ValueError("AQI data list is empty")
        aqi_data = aqi_data[-1]
    if not isinstance(aqi_data, dict):
        raise TypeError("AQI data must be a dictionary after processing")
    for key in ("aqi", "pm25", "value", "data"):
        if key in aqi_data:
            aqi_value = aqi_data[key]
            break
    if aqi_value is None:
        for val in aqi_data.values():
            if isinstance(val, (int, float)):
                aqi_value = val
                break
    if aqi_value is None:
        raise ValueError("Could not determine AQI value from data")

    # Determine alert threshold
    threshold = config.get("AQI_THRESHOLD") or config.get("ALERT_THRESHOLD")
    if threshold is not None:
        try:
            threshold = float(threshold)
        except ValueError:
            logger.warning(f"Invalid threshold '{threshold}'; using default 50.0")
            threshold = 50.0
    else:
        threshold = 50.0

    logger.info(f"AQI: {aqi_value}, Threshold: {threshold}")

    # Check if alert is needed
    if aqi_value < threshold:
        logger.info("AQI below threshold; no alert sent.")
        return {"status": "no_alert", "aqi": aqi_value, "threshold": threshold}

    # Prepare email content
    subject = "AQI Alert - Mahidol University"
    body = f"""\
AQI Alert for Mahidol University

Location: {description}
Coordinates: {latitude}, {longitude}
Country: {country}
State: {state}
City: {city}

Current AQI: {aqi_value}
Threshold: {threshold}

This is an automated alert from the Mahidol AQI monitoring system.
"""

    msg = MIMEText(body)
    msg["Subject"] = subject
    msg["From"] = config.get("SMTP_USER") or config.get("EMAIL_FROM") or "alert@example.com"
    if recipients:
        msg["To"] = recipients[0]

    # SMTP configuration
    smtp_host = config.get("SMTP_HOST", "smtp.gmail.com")
    smtp_port = int(config.get("SMTP_PORT", 587))
    smtp_user = config.get("SMTP_USER")
    smtp_password = config.get("SMTP_PASSWORD")

    if not smtp_user or not smtp_password:
        raise ValueError("SMTP credentials missing in configuration")

    try:
        with smtplib.SMTP(smtp_host, smtp_port) as server:
            server.starttls()
            server.login(smtp_user, smtp_password)
            server.sendmail(
                from_addr=msg["From"],
                to_addrs=recipients,
                msg=msg.as_string()
            )
        logger.info(f"Alert email sent to {len(recipients)} recipient(s).")
        return {"status": "alert_sent", "recipients": recipients, "aqi": aqi_value, "threshold": threshold}
    except Exception as e:
        logger.error(f"Failed to send email: {e}")
        raise


@flow
def mahidol_aqi_alert_flow():
    result = send_alert_email(
        latitude=13.794606,
        longitude=100.327256,
        description="คณะสิ่งแวดล้อมและทรัพยากรศาสตร์ มหาวิทยาลัยมหิดล",
        country="Thailand",
        state="Nakhon Pathom",
        city="Salaya"
    )
    return result


# Note: This flow is intended for manual execution. For scheduled runs, create a Prefect deployment with a schedule.

if __name__ == "__main__":
    mahidol_aqi_alert_flow()