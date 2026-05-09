from dagster import op, job
import json
import smtplib
from email.mime.text import MIMEText
from email.mime.multipart import MIMEMultipart

@op
def alert_email():
    # Load AQI data
    with open('/opt/airflow/data/tmp_mahidol.json', 'r') as f:
        aqi_data = json.load(f)
    
    # Load email recipients
    with open('/opt/airflow/config/pm25_alert_emails.txt', 'r') as f:
        recipients = [line.strip() for line in f.readlines()]
    
    # Load configuration
    with open('/opt/airflow/config/config.conf', 'r') as f:
        config = json.load(f)
    
    # Email parameters (using minimal safe defaults)
    email_host = config.get('email_host', 'smtp.gmail.com')
    email_port = config.get('email_port', 587)
    email_user = config.get('email_user', 'user@example.com')
    email_password = config.get('email_password', 'password')
    
    # Alert thresholds (using minimal safe defaults)
    alert_threshold = config.get('alert_threshold', 50)
    
    # Location parameters
    latitude = 13.794606
    longitude = 100.327256
    description = "คณะสิ่งแวดล้อมและทรัพยากรศาสตร์ มหาวิทยาลัยมหิดล"
    country = "Thailand"
    state = "Nakhon Pathom"
    city = "Salaya"
    
    # Check AQI value and send alert if threshold exceeded
    aqi_value = aqi_data.get('aqi', 0)
    
    if aqi_value > alert_threshold:
        # Create email message
        msg = MIMEMultipart()
        msg['From'] = email_user
        msg['To'] = ', '.join(recipients)
        msg['Subject'] = f"AQI Alert: {aqi_value} at {description}"
        
        body = f"""
        AQI Alert Notification
        
        Location: {description}
        Coordinates: {latitude}, {longitude}
        {city}, {state}, {country}
        
        Current AQI: {aqi_value}
        Alert Threshold: {alert_threshold}
        
        Air quality has exceeded safe levels.
        """
        
        msg.attach(MIMEText(body, 'plain'))
        
        # Send email
        try:
            server = smtplib.SMTP(email_host, email_port)
            server.starttls()
            server.login(email_user, email_password)
            server.sendmail(email_user, recipients, msg.as_string())
            server.quit()
            print(f"Email alert sent successfully for AQI value: {aqi_value}")
        except Exception as e:
            print(f"Failed to send email alert: {str(e)}")
            raise
    else:
        print(f"AQI value {aqi_value} below threshold {alert_threshold}, no alert sent")

@job
def mahidol_aqi_pipeline_v2_alert_1():
    alert_email()

if __name__ == "__main__":
    mahidol_aqi_pipeline_v2_alert_1.execute_in_process()