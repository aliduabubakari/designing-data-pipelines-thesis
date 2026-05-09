from prefect import flow, task
import json
import smtplib
from email.mime.text import MIMEText
from email.mime.multipart import MIMEMultipart
import configparser
from typing import Dict, List, Any


@task(name="alert_email")
def alert_email(
    data_file: str = "/opt/airflow/data/tmp_mahidol.json",
    emails_file: str = "/opt/airflow/config/pm25_alert_emails.txt",
    config_file: str = "/opt/airflow/config/config.conf",
    latitude: float = 13.794606,
    longitude: float = 100.327256,
    description: str = "คณะสิ่งแวดล้อมและทรัพยากรศาสตร์ มหาวิทยาลัยมหิดล",
    country: str = "Thailand",
    state: str = "Nakhon Pathom",
    city: str = "Salaya"
) -> Dict[str, Any]:
    """
    Send email alerts based on AQI values in the prepared Mahidol dataset.
    Reads data from JSON file, recipient list, and configuration.
    Sends an HTML email via Gmail SMTP if max AQI exceeds threshold.
    Returns a dictionary with status and details.
    """
    # Read recipient emails
    with open(emails_file, "r", encoding="utf-8") as f:
        recipients = [
            line.strip() for line in f if line.strip() and not line.startswith("#")
        ]

    # Read configuration into a flat dictionary
    config_dict = {}
    parser = configparser.ConfigParser()
    parser.read(config_file)
    if parser.sections():
        for section in parser.sections():
            for key, value in parser.items(section):
                config_dict[key] = value
    else:
        # Fallback: parse as simple key=value lines (no sections)
        with open(config_file, "r", encoding="utf-8") as f:
            for line in f:
                line = line.strip()
                if line and not line.startswith("#") and "=" in line:
                    key, value = line.split("=", 1)
                    config_dict[key.strip()] = value.strip()

    # Extract SMTP settings
    smtp_host = config_dict.get("smtp_host", "smtp.gmail.com")
    smtp_port = int(config_dict.get("smtp_port", 587))
    smtp_username = config_dict.get("smtp_username") or config_dict.get("username")
    smtp_password = config_dict.get("smtp_password") or config_dict.get("password")

    if not smtp_username or not smtp_password:
        raise ValueError("SMTP username and password must be provided in config file")

    # Extract AQI threshold
    aqi_threshold = float(config_dict.get("aqi_threshold", 50))

    # Read AQI data
    with open(data_file, "r", encoding="utf-8") as f:
        data = json.load(f)

    # Extract AQI values from data
    aqi_values: List[float] = []
    if isinstance(data, list):
        for item in data:
            aqi = None
            for key in ["aqi", "pm2.5", "pm25", "PM2.5", "PM25"]:
                if key in item:
                    try:
                        aqi = float(item[key])
                        break
                    except (ValueError, TypeError):
                        continue
            if aqi is not None:
                aqi_values.append(aqi)
    elif isinstance(data, dict):
        for key in ["aqi", "pm2.5", "pm25", "PM2.5", "PM25"]:
            if key in data:
                try:
                    aqi_values.append(float(data[key]))
                    break
                except (ValueError, TypeError):
                    continue

    if not aqi_values:
        raise ValueError("No AQI values found in data file")

    max_aqi = max(aqi_values)

    # If below threshold, no alert
    if max_aqi <= aqi_threshold:
        return {
            "status": "no_alert",
            "max_aqi": max_aqi,
            "threshold": aqi_threshold,
            "recipients": recipients,
        }

    # Construct email content (HTML)
    subject = f"AQI Alert for Mahidol University - {max_aqi:.1f}"
    body = f"""
    <html>
    <body>
        <p><strong>Location:</strong> {description}<br>
        {city}, {state}, {country}<br>
        Coordinates: {latitude}, {longitude}</p>
        <p><strong>Air Quality Alert:</strong> The current AQI level is <span style="color: red; font-weight: bold;">{max_aqi:.1f}</span>, which exceeds the threshold of {aqi_threshold}.</p>
        <p><strong>Detailed Data:</strong></p>
        <table border="1" cellpadding="5" cellspacing="0">
            <tr><th>Record</th><th>AQI Value</th></tr>
    """
    for i, aqi in enumerate(aqi_values, 1):
        body += f"<tr><td>{i}</td><td>{aqi:.1f}</td></tr>"
    body += """
        </table>
        <p>This is an automated alert from the Mahidol AQI Monitoring System.</p>
    </body>
    </html>
    """

    # Create MIME message
    msg = MIMEMultipart()
    msg["From"] = smtp_username
    msg["To"] = ", ".join(recipients)
    msg["Subject"] = subject
    msg.attach(MIMEText(body, "html"))

    # Send email
    with smtplib.SMTP(smtp_host, smtp_port) as server:
        server.starttls()
        server.login(smtp_username, smtp_password)
        server.send_message(msg)

    return {
        "status": "alert_sent",
        "max_aqi": max_aqi,
        "threshold": aqi_threshold,
        "recipients": recipients,
        "smtp_host": smtp_host,
        "smtp_port": smtp_port,
    }


@flow(name="mahidol_aqi_pipeline_v2_alert_1")
def mahidol_aqi_alert_flow() -> Dict[str, Any]:
    """
    Mahidol AQI Alert Pipeline: Sends email alerts based on AQI values.
    Schedule: manual (for production, consider scheduling via Prefect deployments).
    """
    result = alert_email()
    return result


if __name__ == "__main__":
    mahidol_aqi_alert_flow()