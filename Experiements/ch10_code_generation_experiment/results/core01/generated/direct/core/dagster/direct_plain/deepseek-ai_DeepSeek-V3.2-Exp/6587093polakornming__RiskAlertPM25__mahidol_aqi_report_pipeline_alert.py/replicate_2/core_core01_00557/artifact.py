import json
import smtplib
from email.mime.text import MIMEText
from email.mime.multipart import MIMEMultipart
from dagster import op, job, get_dagster_logger

@op
def alert_email():
    """
    Send email alerts based on AQI values in the prepared Mahidol dataset.
    """
    logger = get_dagster_logger()
    
    # Parameters from pipeline description
    LATITUDE = 13.794606
    LONGITUDE = 100.327256
    DESCRIPTION = "คณะสิ่งแวดล้อมและทรัพยากรศาสตร์ มหาวิทยาลัยมหิดล"
    COUNTRY = "Thailand"
    STATE = "Nakhon Pathom"
    CITY = "Salaya"
    
    # File paths from pipeline description
    data_file = "/opt/airflow/data/tmp_mahidol.json"
    emails_file = "/opt/airflow/config/pm25_alert_emails.txt"
    config_file = "/opt/airflow/config/config.conf"
    
    try:
        # Load AQI data
        with open(data_file, 'r') as f:
            aqi_data = json.load(f)
        
        # Load recipient emails
        with open(emails_file, 'r') as f:
            recipient_emails = [line.strip() for line in f if line.strip()]
        
        # Load configuration
        config = {}
        with open(config_file, 'r') as f:
            for line in f:
                line = line.strip()
                if line and '=' in line:
                    key, value = line.split('=', 1)
                    config[key.strip()] = value.strip()
        
        # Extract AQI value (assuming structure)
        # This is a simplified assumption - adjust based on actual JSON structure
        aqi_value = aqi_data.get('aqi', aqi_data.get('PM25', 0))
        
        # Email configuration
        smtp_server = config.get('smtp_server', 'smtp.gmail.com')
        smtp_port = int(config.get('smtp_port', 587))
        sender_email = config.get('sender_email', 'alert@example.com')
        sender_password = config.get('sender_password', '')
        
        # Alert threshold
        alert_threshold = int(config.get('alert_threshold', 50))
        
        # Check if alert should be sent
        if aqi_value > alert_threshold:
            # Create email message
            subject = f"AQI Alert: {aqi_value} at {DESCRIPTION}"
            body = f"""
            AQI Alert Notification
            
            Location: {DESCRIPTION}
            Coordinates: {LATITUDE}, {LONGITUDE}
            {CITY}, {STATE}, {COUNTRY}
            
            Current AQI: {aqi_value}
            Alert Threshold: {alert_threshold}
            
            This is an automated alert from the Mahidol AQI Monitoring System.
            """
            
            msg = MIMEMultipart()
            msg['From'] = sender_email
            msg['To'] = ', '.join(recipient_emails)
            msg['Subject'] = subject
            msg.attach(MIMEText(body, 'plain'))
            
            # Send email
            with smtplib.SMTP(smtp_server, smtp_port) as server:
                server.starttls()
                server.login(sender_email, sender_password)
                server.send_message(msg)
            
            logger.info(f"Alert email sent to {len(recipient_emails)} recipients")
            return f"Alert sent for AQI value: {aqi_value}"
        else:
            logger.info(f"AQI value {aqi_value} below threshold {alert_threshold}, no alert sent")
            return f"No alert needed (AQI: {aqi_value})"
    
    except FileNotFoundError as e:
        logger.error(f"File not found: {e}")
        raise
    except json.JSONDecodeError as e:
        logger.error(f"Invalid JSON in data file: {e}")
        raise
    except smtplib.SMTPException as e:
        logger.error(f"Failed to send email: {e}")
        raise
    except Exception as e:
        logger.error(f"Unexpected error in alert_email: {e}")
        raise

@job
def mahidol_aqi_pipeline_v2_alert_1():
    """
    Mahidol AQI Alert Pipeline
    Sends email alerts based on AQI values in prepared Mahidol dataset.
    """
    alert_email()

if __name__ == "__main__":
    mahidol_aqi_pipeline_v2_alert_1.execute_in_process()