import json
import smtplib
import logging
from email.mime.text import MIMEText
from email.mime.multipart import MIMEMultipart
from dagster import op, job

logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)


@op
def alert_email(context) -> str:
    """
    Send email alerts based on AQI values from prepared Mahidol dataset.
    
    Reads:
    - /opt/airflow/data/tmp_mahidol.json (AQI data)
    - /opt/airflow/config/pm25_alert_emails.txt (recipient list)
    - /opt/airflow/config/config.conf (SMTP config, thresholds)
    
    Sends email via Gmail SMTP if AQI exceeds threshold.
    """
    # File paths (from pipeline description)
    aqi_data_path = "/opt/airflow/data/tmp_mahidol.json"
    recipients_path = "/opt/airflow/config/pm25_alert_emails.txt"
    config_path = "/opt/airflow/config/config.conf"
    
    # Fixed parameters (from pipeline description)
    latitude = "13.794606"
    longitude = "100.327256"
    description = "คณะสิ่งแวดล้อมและทรัพยากรศาสตร์ มหาวิทยาลัยมหิดล"
    country = "Thailand"
    state = "Nakhon Pathom"
    city = "Salaya"
    
    try:
        # Load AQI data
        with open(aqi_data_path, 'r') as f:
            aqi_data = json.load(f)
        logger.info(f"Loaded AQI data from {aqi_data_path}")
        
        # Extract AQI value (assume structure: {'aqi': value} or {'pm25': value})
        aqi_value = None
        if 'aqi' in aqi_data:
            aqi_value = aqi_data['aqi']
        elif 'pm25' in aqi_data:
            aqi_value = aqi_data['pm25']
        else:
            # Try to find any numeric value in top-level keys
            for key, value in aqi_data.items():
                if isinstance(value, (int, float)):
                    aqi_value = value
                    break
            if aqi_value is None:
                raise ValueError("No AQI/PM2.5 value found in data file")
        
        logger.info(f"AQI/PM2.5 value: {aqi_value}")
        
        # Load recipients
        with open(recipients_path, 'r') as f:
            recipients = [line.strip() for line in f if line.strip()]
        if not recipients:
            raise ValueError("No recipient emails found in file")
        logger.info(f"Recipients: {recipients}")
        
        # Load config (simple key=value format)
        config = {}
        with open(config_path, 'r') as f:
            for line in f:
                line = line.strip()
                if line and not line.startswith('#') and '=' in line:
                    key, value = line.split('=', 1)
                    config[key.strip()] = value.strip()
        
        # Extract SMTP config with defaults
        smtp_server = config.get('smtp_server', 'smtp.gmail.com')
        smtp_port = int(config.get('smtp_port', 587))
        sender_email = config.get('sender_email')
        sender_password = config.get('sender_password')
        aqi_threshold = float(config.get('aqi_threshold', 50.0))
        
        if not sender_email or not sender_password:
            raise ValueError("SMTP credentials (sender_email, sender_password) missing in config")
        
        logger.info(f"SMTP: {smtp_server}:{smtp_port}, threshold: {aqi_threshold}")
        
        # Check threshold
        if aqi_value <= aqi_threshold:
            logger.info(f"AQI {aqi_value} below threshold {aqi_threshold}, no email sent")
            return f"No alert: AQI {aqi_value} <= threshold {aqi_threshold}"
        
        # Prepare email content
        subject = f"AQI Alert: {aqi_value} - Mahidol University"
        
        body = f"""
        <html>
        <body>
            <h2>AQI Alert for Mahidol University</h2>
            <p><strong>Location:</strong> {description}<br>
            <strong>Coordinates:</strong> {latitude}, {longitude}<br>
            <strong>Region:</strong> {city}, {state}, {country}</p>
            <p><strong>Current AQI/PM2.5:</strong> {aqi_value}</p>
            <p><strong>Threshold:</strong> {aqi_threshold}</p>
            <p>This is an automated alert from the Mahidol AQI monitoring system.</p>
        </body>
        </html>
        """
        
        # Create message
        msg = MIMEMultipart()
        msg['From'] = sender_email
        msg['To'] = ', '.join(recipients)
        msg['Subject'] = subject
        msg.attach(MIMEText(body, 'html'))
        
        # Send email
        with smtplib.SMTP(smtp_server, smtp_port) as server:
            server.starttls()
            server.login(sender_email, sender_password)
            server.send_message(msg)
        
        logger.info(f"Alert email sent to {len(recipients)} recipients")
        return f"Email sent: AQI {aqi_value} > threshold {aqi_threshold}"
        
    except FileNotFoundError as e:
        logger.error(f"File not found: {e}")
        raise
    except Exception as e:
        logger.error(f"Failed to send alert email: {e}")
        raise


@job
def mahidol_aqi_pipeline_v2_alert_1():
    """Mahidol AQI Alert Pipeline - single-step alert job."""
    alert_email()


if __name__ == '__main__':
    result = mahidol_aqi_pipeline_v2_alert_1.execute_in_process()
    logger.info(f"Pipeline execution result: {result}")