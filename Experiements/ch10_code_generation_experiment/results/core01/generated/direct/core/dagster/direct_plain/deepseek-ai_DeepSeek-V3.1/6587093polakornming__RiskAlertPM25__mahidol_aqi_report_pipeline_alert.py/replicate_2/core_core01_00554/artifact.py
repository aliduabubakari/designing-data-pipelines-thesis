from dagster import op, job, Nothing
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
    
    # Extract email credentials and alert thresholds from config
    # Assuming config structure contains these values
    email_user = config.get('email_user', '')
    email_password = config.get('email_password', '')
    alert_threshold = config.get('alert_threshold', 100)
    
    # Location parameters
    latitude = 13.794606
    longitude = 100.327256
    description = "คณะสิ่งแวดล้อมและทรัพยากรศาสตร์ มหาวิทยาลัยมหิดล"
    country = "Thailand"
    state = "Nakhon Pathom"
    city = "Salaya"
    
    # Check AQI value against threshold
    # Assuming aqi_data structure contains PM2.5 value
    pm25_value = aqi_data.get('pm25', 0)
    
    if pm25_value > alert_threshold:
        # Compose email
        subject = f"AQI Alert: PM2.5 Level {pm25_value} μg/m³ at {description}"
        body = f"""
        AQI Alert Notification
        
        Location: {description}
        Coordinates: {latitude}, {longitude}
        City: {city}, {state}, {country}
        
        Current PM2.5 Level: {pm25_value} μg/m³
        Alert Threshold: {alert_threshold} μg/m³
        
        This is an automated alert from the Mahidol AQI Monitoring System.
        """
        
        # Send email to all recipients
        for recipient in recipients:
            msg = MIMEMultipart()
            msg['From'] = email_user
            msg['To'] = recipient
            msg['Subject'] = subject
            
            msg.attach(MIMEText(body, 'plain'))
            
            try:
                server = smtplib.SMTP('smtp.gmail.com', 587)
                server.starttls()
                server.login(email_user, email_password)
                server.sendmail(email_user, recipient, msg.as_string())
                server.quit()
                print(f"Alert email sent to {recipient}")
            except Exception as e:
                print(f"Failed to send email to {recipient}: {str(e)}")
    
    return f"Alert process completed for PM2.5 value: {pm25_value}"

@job
def mahidol_aqi_pipeline_v2_alert_1():
    alert_email()

if __name__ == '__main__':
    mahidol_aqi_pipeline_v2_alert_1.execute_in_process()