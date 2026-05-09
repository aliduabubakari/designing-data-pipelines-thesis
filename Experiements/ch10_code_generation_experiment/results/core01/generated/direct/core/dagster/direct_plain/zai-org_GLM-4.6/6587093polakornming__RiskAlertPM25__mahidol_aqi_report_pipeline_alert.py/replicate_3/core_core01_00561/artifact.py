import json
import smtplib
from email.mime.text import MIMEText
from email.mime.multipart import MIMEMultipart
from pathlib import Path
from dagster import op, job, In, Out


@op(
    out=Out(description="Email alert notification result")
)
def alert_email() -> str:
    """Send email alerts based on AQI values in the prepared Mahidol dataset."""
    
    # Configuration parameters
    LATITUDE = "13.794606"
    LONGITUDE = "100.327256"
    DESCRIPTION = "คณะสิ่งแวดล้อมและทรัพยากรศาสตร์ มหาวิทยาลัยมหิดล"
    COUNTRY = "Thailand"
    STATE = "Nakhon Pathom"
    CITY = "Salaya"
    
    # File paths
    data_file = Path("/opt/airflow/data/tmp_mahidol.json")
    emails_file = Path("/opt/airflow/config/pm25_alert_emails.txt")
    config_file = Path("/opt/airflow/config/config.conf")
    
    # Read AQI data
    try:
        with open(data_file, 'r', encoding='utf-8') as f:
            aqi_data = json.load(f)
    except FileNotFoundError:
        return f"Error: AQI data file not found at {data_file}"
    except json.JSONDecodeError:
        return f"Error: Invalid JSON in AQI data file at {data_file}"
    
    # Read email recipients
    try:
        with open(emails_file, 'r', encoding='utf-8') as f:
            email_recipients = [line.strip() for line in f if line.strip()]
    except FileNotFoundError:
        return f"Error: Email recipients file not found at {emails_file}"
    
    # Read configuration (simplified - assuming email credentials are here)
    email_config = {
        'smtp_server': 'smtp.gmail.com',
        'smtp_port': 587,
        'sender_email': 'alerts@mahidol.edu',  # Default placeholder
        'sender_password': 'password'  # Default placeholder
    }
    
    try:
        with open(config_file, 'r', encoding='utf-8') as f:
            for line in f:
                if '=' in line:
                    key, value = line.strip().split('=', 1)
                    email_config[key.strip()] = value.strip()
    except FileNotFoundError:
        pass  # Use defaults if config file not found
    
    # Check AQI values and determine if alert is needed
    # Assuming AQI data structure has PM2.5 values
    pm25_value = aqi_data.get('pm25', 0) if isinstance(aqi_data, dict) else 0
    aqi_level = aqi_data.get('aqi', 0) if isinstance(aqi_data, dict) else 0
    
    # Simple alert threshold (can be configured)
    alert_threshold = 35  # PM2.5 threshold in µg/m³
    
    if pm25_value <= alert_threshold:
        return f"No alert needed. PM2.5 value: {pm25_value} (threshold: {alert_threshold})"
    
    # Prepare email content
    subject = f"AQI Alert: {CITY}, {STATE} - PM2.5: {pm25_value} µg/m³"
    
    body = f"""
    Air Quality Alert for {DESCRIPTION}
    
    Location: {CITY}, {STATE}, {COUNTRY}
    Coordinates: {LATITUDE}, {LONGITUDE}
    
    Current PM2.5 Level: {pm25_value} µg/m³
    AQI Level: {aqi_level}
    
    This is an automated alert from the Mahidol University Environmental Monitoring System.
    
    Please take necessary precautions if PM2.5 levels are elevated.
    """
    
    # Send email
    try:
        msg = MIMEMultipart()
        msg['From'] = email_config['sender_email']
        msg['To'] = ', '.join(email_recipients)
        msg['Subject'] = subject
        msg.attach(MIMEText(body, 'plain', 'utf-8'))
        
        server = smtplib.SMTP(email_config['smtp_server'], int(email_config['smtp_port']))
        server.starttls()
        server.login(email_config['sender_email'], email_config['sender_password'])
        
        text = msg.as_string()
        server.sendmail(email_config['sender_email'], email_recipients, text)
        server.quit()
        
        return f"Alert email sent successfully to {len(email_recipients)} recipients. PM2.5: {pm25_value}"
        
    except Exception as e:
        return f"Failed to send email alert: {str(e)}"


@job(
    name="mahidol_aqi_pipeline_v2_alert_1",
    description="Send AQI-based email alerts using Mahidol AQI data and local notification configuration"
)
def mahidol_aqi_alert_job():
    """Mahidol AQI Alert Pipeline - sends email alerts based on PM2.5 levels."""
    alert_email()


if __name__ == "__main__":
    mahidol_aqi_alert_job.execute_in_process()