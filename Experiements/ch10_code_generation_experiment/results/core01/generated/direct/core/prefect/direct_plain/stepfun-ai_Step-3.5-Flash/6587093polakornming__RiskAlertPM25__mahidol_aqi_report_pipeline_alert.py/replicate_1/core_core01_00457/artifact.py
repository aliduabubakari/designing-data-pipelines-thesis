from prefect import flow, task
import json
import configparser
import smtplib
from email.mime.text import MIMEText
from email.mime.multipart import MIMEMultipart
import os

@task
def alert_email_task():
    """
    Send email alerts based on AQI values in the prepared Mahidol dataset.
    Reads data from JSON file, email list, and config.
    """
    # File paths
    aqi_data_path = "/opt/airflow/data/tmp_mahidol.json"
    email_list_path = "/opt/airflow/config/pm25_alert_emails.txt"
    config_path = "/opt/airflow/config/config.conf"
    
    # Location parameters (static for Mahidol)
    latitude = 13.794606
    longitude = 100.327256
    description = "คณะสิ่งแวดล้อมและทรัพยากรศาสตร์ มหาวิทยาลัยมหิดล"
    country = "Thailand"
    state = "Nakhon Pathom"
    city = "Salaya"
    
    # Read AQI data
    try:
        with open(aqi_data_path, 'r') as f:
            aqi_data = json.load(f)
    except FileNotFoundError:
        raise ValueError(f"AQI data file not found: {aqi_data_path}")
    except json.JSONDecodeError:
        raise ValueError(f"AQI data file is not valid JSON: {aqi_data_path}")
    
    # Read email list
    try:
        with open(email_list_path, 'r') as f:
            email_list = [line.strip() for line in f if line.strip()]
    except FileNotFoundError:
        raise ValueError(f"Email list file not found: {email_list_path}")
    
    if not email_list:
        raise ValueError("Email list is empty")
    
    # Read config
    config = configparser.ConfigParser()
    try:
        config.read(config_path)
    except Exception as e:
        raise ValueError(f"Failed to read config file: {config_path}, error: {e}")
    
    # Extract SMTP settings with fallbacks to environment variables
    smtp_host = config.get('smtp', 'host', fallback='smtp.gmail.com')
    smtp_port = config.getint('smtp', 'port', fallback=587)
    smtp_user = config.get('smtp', 'user', fallback=os.getenv('SMTP_USER'))
    smtp_password = config.get('smtp', 'password', fallback=os.getenv('SMTP_PASSWORD'))
    sender_email = config.get('smtp', 'sender', fallback=smtp_user)
    
    # Alert threshold for PM2.5 (or AQI). Default to 35.0 if not specified.
    threshold = config.getfloat('alerts', 'pm25_threshold', fallback=35.0)
    
    # Extract numeric PM2.5/AQI value from data (structure may vary)
    pm25_value = None
    if isinstance(aqi_data, dict):
        pm25_value = aqi_data.get('pm25') or aqi_data.get('value') or aqi_data.get('aqi')
        if pm25_value is None:
            for v in aqi_data.values():
                if isinstance(v, (int, float)):
                    pm25_value = v
                    break
    elif isinstance(aqi_data, list) and aqi_data:
        first = aqi_data[0]
        if isinstance(first, dict):
            pm25_value = first.get('pm25') or first.get('value') or first.get('aqi')
        elif isinstance(first, (int, float)):
            pm25_value = first
    
    if pm25_value is None:
        raise ValueError("Could not extract a numeric PM2.5/AQI value from the data file")
    
    # Only send alert if value exceeds threshold
    if pm25_value <= threshold:
        return {"status": "no_alert", "pm25_value": pm25_value, "threshold": threshold}
    
    # Prepare email content
    subject = f"AQI Alert for Mahidol University - PM2.5: {pm25_value} µg/m³"
    body = f"""
    <h2>Air Quality Alert</h2>
    <p><strong>Location:</strong> {description}<br>
    {city}, {state}, {country}<br>
    Coordinates: {latitude}, {longitude}</p>
    <p><strong>Current PM2.5 Level:</strong> {pm25_value} µg/m³</p>
    <p><strong>Threshold:</strong> {threshold} µg/m³</p>
    <p>This is an automated alert from the Mahidol AQI monitoring system.</p>
    """
    
    # Send email to each recipient
    sent_count = 0
    failed_emails = []
    
    try:
        server = smtplib.SMTP(smtp_host, smtp_port)
        server.starttls()
        if smtp_user and smtp_password:
            server.login(smtp_user, smtp_password)
    except Exception as e:
        raise ConnectionError(f"Failed to connect to SMTP server: {smtp_host}:{smtp_port}, error: {e}")
    
    try:
        for recipient in email_list:
            msg = MIMEMultipart()
            msg['From'] = sender_email or smtp_user
            msg['To'] = recipient
            msg['Subject'] = subject
            msg.attach(MIMEText(body, 'html'))
            try:
                server.sendmail(sender_email or smtp_user, recipient, msg.as_string())
                sent_count += 1
            except Exception as e:
                failed_emails.append(recipient)
                print(f"Failed to send email to {recipient}: {e}")
    finally:
        server.quit()
    
    return {
        "status": "alert_sent",
        "pm25_value": pm25_value,
        "threshold": threshold,
        "sent_count": sent_count,
        "failed_emails": failed_emails,
        "recipients": email_list
    }

@flow
def mahidol_aqi_pipeline_v2_alert_1():
    """
    Mahidol AQI Alert Pipeline
    Sends email alerts based on AQI values.
    Schedule: manual (for scheduled runs, deploy with a schedule)
    """
    result = alert_email_task()
    return result

if __name__ == '__main__':
    mahidol_aqi_pipeline_v2_alert_1()