import json
import smtplib
from email.mime.text import MIMEText
from email.mime.multipart import MIMEMultipart
import os
from dagster import op, job, Config, OpExecutionContext

class AlertEmailConfig(Config):
    latitude: float = 13.794606
    longitude: float = 100.327256
    description: str = "คณะสิ่งแวดล้อมและทรัพยากรศาสตร์ มหาวิทยาลัยมหิดล"
    country: str = "Thailand"
    state: str = "Nakhon Pathom"
    city: str = "Salaya"
    smtp_server: str = "smtp.gmail.com"
    smtp_port: int = 587
    smtp_username: str = ""
    smtp_password: str = ""

@op
def alert_email(context: OpExecutionContext, config: AlertEmailConfig):
    """Send email alerts based on AQI values in the prepared Mahidol dataset."""
    
    # Read AQI data
    aqi_data_path = "/opt/airflow/data/tmp_mahidol.json"
    if not os.path.exists(aqi_data_path):
        raise FileNotFoundError(f"AQI data file not found: {aqi_data_path}")
    
    with open(aqi_data_path, 'r') as f:
        aqi_data = json.load(f)
    
    # Read email recipients
    emails_path = "/opt/airflow/config/pm25_alert_emails.txt"
    if not os.path.exists(emails_path):
        raise FileNotFoundError(f"Email recipients file not found: {emails_path}")
    
    with open(emails_path, 'r') as f:
        recipients = [line.strip() for line in f if line.strip()]
    
    # Read configuration
    config_path = "/opt/airflow/config/config.conf"
    if not os.path.exists(config_path):
        raise FileNotFoundError(f"Config file not found: {config_path}")
    
    # Parse config file (assuming simple key=value format)
    config_dict = {}
    with open(config_path, 'r') as f:
        for line in f:
            line = line.strip()
            if line and '=' in line:
                key, value = line.split('=', 1)
                config_dict[key.strip()] = value.strip()
    
    # Extract AQI value from data (adjust based on actual structure)
    # Assuming aqi_data contains PM2.5 value
    pm25_value = aqi_data.get('pm25', aqi_data.get('PM2.5', 0))
    
    # Determine alert level
    if pm25_value > 150:
        alert_level = "Hazardous"
        color = "red"
    elif pm25_value > 100:
        alert_level = "Unhealthy"
        color = "purple"
    elif pm25_value > 50:
        alert_level = "Unhealthy for Sensitive Groups"
        color = "orange"
    else:
        alert_level = "Moderate or Good"
        color = "green"
    
    # Prepare email content
    subject = f"AQI Alert: PM2.5 Level {alert_level} at Mahidol University"
    
    body = f"""
    <html>
    <body>
        <h2>AQI Alert Notification</h2>
        <p><strong>Location:</strong> {config.description}</p>
        <p><strong>Coordinates:</strong> {config.latitude}, {config.longitude}</p>
        <p><strong>Address:</strong> {config.city}, {config.state}, {config.country}</p>
        <hr>
        <p><strong>Current PM2.5 Level:</strong> <span style="color:{color};font-weight:bold;">{pm25_value} µg/m³</span></p>
        <p><strong>Alert Level:</strong> {alert_level}</p>
        <hr>
        <p>This is an automated alert from the Mahidol AQI Monitoring System.</p>
        <p>Please take appropriate precautions based on the air quality level.</p>
    </body>
    </html>
    """
    
    # Send emails to all recipients
    smtp_username = config.smtp_username or config_dict.get('smtp_username', '')
    smtp_password = config.smtp_password or config_dict.get('smtp_password', '')
    
    if not smtp_username or not smtp_password:
        context.log.warning("SMTP credentials not configured. Skipping email send.")
        return {"status": "skipped", "recipients": recipients, "alert_level": alert_level}
    
    sent_count = 0
    for recipient in recipients:
        try:
            msg = MIMEMultipart()
            msg['From'] = smtp_username
            msg['To'] = recipient
            msg['Subject'] = subject
            
            msg.attach(MIMEText(body, 'html'))
            
            with smtplib.SMTP(config.smtp_server, config.smtp_port) as server:
                server.starttls()
                server.login(smtp_username, smtp_password)
                server.send_message(msg)
            
            sent_count += 1
            context.log.info(f"Alert email sent to {recipient}")
        except Exception as e:
            context.log.error(f"Failed to send email to {recipient}: {e}")
    
    context.log.info(f"Successfully sent {sent_count} out of {len(recipients)} alert emails")
    
    return {
        "status": "completed",
        "emails_sent": sent_count,
        "total_recipients": len(recipients),
        "pm25_value": pm25_value,
        "alert_level": alert_level,
        "location": {
            "latitude": config.latitude,
            "longitude": config.longitude,
            "description": config.description
        }
    }

@job
def mahidol_aqi_pipeline_v2_alert_1():
    """Send AQI-based email alerts using previously prepared Mahidol AQI data."""
    alert_email()

if __name__ == "__main__":
    result = mahidol_aqi_pipeline_v2_alert_1.execute_in_process()