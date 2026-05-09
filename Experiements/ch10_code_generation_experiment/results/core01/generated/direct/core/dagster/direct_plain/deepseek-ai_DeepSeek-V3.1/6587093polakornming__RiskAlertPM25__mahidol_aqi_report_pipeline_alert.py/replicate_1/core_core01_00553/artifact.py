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
        config = {}
        for line in f:
            if '=' in line:
                key, value = line.strip().split('=', 1)
                config[key] = value
    
    # Extract email credentials from config (assuming format)
    email_user = config.get('email_user', '')
    email_password = config.get('email_password', '')
    
    # Location parameters
    latitude = 13.794606
    longitude = 100.327256
    description = "คณะสิ่งแวดล้อมและทรัพยากรศาสตร์ มหาวิทยาลัยมหิดล"
    country = "Thailand"
    state = "Nakhon Pathom"
    city = "Salaya"
    
    # Extract AQI value (assuming structure)
    # This is a placeholder - adjust based on actual JSON structure
    aqi_value = aqi_data.get('aqi', 0)
    
    # Check if alert should be sent (placeholder threshold)
    if aqi_value > 50:  # Example threshold
        # Compose email
        subject = f"AQI Alert for {description}"
        body = f"""
        AQI Alert!
        
        Location: {description}
        Coordinates: {latitude}, {longitude}
        {city}, {state}, {country}
        
        Current AQI: {aqi_value}
        
        Please take necessary precautions.
        """
        
        # Send email to each recipient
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
                server.send_message(msg)
                server.quit()
                print(f"Alert email sent to {recipient}")
            except Exception as e:
                print(f"Failed to send email to {recipient}: {e}")
    
    return f"Processed AQI alert with value {aqi_value}"

@job
def mahidol_aqi_pipeline_v2_alert_1():
    alert_email()

if __name__ == '__main__':
    mahidol_aqi_pipeline_v2_alert_1.execute_in_process()