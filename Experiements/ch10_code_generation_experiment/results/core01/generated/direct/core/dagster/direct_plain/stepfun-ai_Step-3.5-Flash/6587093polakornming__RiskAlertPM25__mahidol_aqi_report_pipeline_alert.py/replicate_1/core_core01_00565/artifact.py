import json
import smtplib
import configparser
from email.mime.text import MIMEText
from email.mime.multipart import MIMEMultipart
from dagster import op, job, OpExecutionContext

@op
def alert_email(context: OpExecutionContext) -> str:
    """
    Send email alerts based on AQI values in the prepared Mahidol dataset.
    
    Reads AQI data from JSON file, alert recipients from text file, and
    email configuration from config file, then sends alert emails.
    """
    # Fixed location parameters from pipeline description
    LATITUDE = 13.794606
    LONGITUDE = 100.327256
    DESCRIPTION = "คณะสิ่งแวดล้อมและทรัพยากรศาสตร์ มหาวิทยาลัยมหิดล"
    COUNTRY = "Thailand"
    STATE = "Nakhon Pathom"
    CITY = "Salaya"
    
    # File paths (hardcoded as per pipeline description)
    aqi_data_path = "/opt/airflow/data/tmp_mahidol.json"
    alert_emails_path = "/opt/airflow/config/pm25_alert_emails.txt"
    config_path = "/opt/airflow/config/config.conf"
    
    try:
        # Read AQI data
        with open(aqi_data_path, 'r') as f:
            aqi_data = json.load(f)
        context.log.info(f"Loaded AQI data: {aqi_data}")
        
        # Read alert email list
        with open(alert_emails_path, 'r') as f:
            alert_emails = [line.strip() for line in f if line.strip()]
        context.log.info(f"Loaded {len(alert_emails)} alert recipients")
        
        # Read configuration
        config = configparser.ConfigParser()
        config.read(config_path)
        
        # Extract email configuration with safe defaults
        smtp_server = config.get('email', 'smtp_server', fallback='smtp.gmail.com')
        smtp_port = config.getint('email', 'smtp_port', fallback=587)
        sender_email = config.get('email', 'sender_email', fallback='')
        sender_password = config.get('email', 'password', fallback='')
        aqi_threshold = config.getint('alerts', 'aqi_threshold', fallback=50)
        
        if not sender_email or not sender_password:
            raise ValueError("Email credentials not configured in config.conf")
        
        # Extract AQI value (assuming structure from typical AQI reports)
        aqi_value = aqi_data.get('aqi') or aqi_data.get('pm25') or aqi_data.get('value')
        if aqi_value is None:
            # Try to find first numeric value in data
            for key, value in aqi_data.items():
                if isinstance(value, (int, float)):
                    aqi_value = value
                    break
            if aqi_value is None:
                raise ValueError("Could not extract AQI value from data file")
        
        # Check if alert should be sent
        if aqi_value <= aqi_threshold:
            context.log.info(f"AQI {aqi_value} below threshold {aqi_threshold}, no alert sent")
            return f"No alert: AQI {aqi_value} <= threshold {aqi_threshold}"
        
        # Prepare email content
        subject = f"AQI Alert for {CITY} - Current AQI: {aqi_value}"
        
        body = f"""
        <html>
        <body>
            <h2>AQI Alert Notification</h2>
            <p><strong>Location:</strong> {DESCRIPTION}<br>
            <strong>Coordinates:</strong> {LATITUDE}, {LONGITUDE}<br>
            <strong>Area:</strong> {CITY}, {STATE}, {COUNTRY}</p>
            <p><strong>Current PM2.5/AQI:</strong> {aqi_value}<br>
            <strong>Alert Threshold:</strong> {aqi_threshold}</p>
            <p>This is an automated alert from the Mahidol AQI monitoring system.</p>
        </body>
        </html>
        """
        
        # Send emails to all recipients
        sent_count = 0
        with smtplib.SMTP(smtp_server, smtp_port) as server:
            server.starttls()
            server.login(sender_email, sender_password)
            
            for recipient in alert_emails:
                try:
                    msg = MIMEMultipart()
                    msg['From'] = sender_email
                    msg['To'] = recipient
                    msg['Subject'] = subject
                    msg.attach(MIMEText(body, 'html'))
                    
                    server.send_message(msg)
                    sent_count += 1
                    context.log.info(f"Sent alert email to {recipient}")
                except Exception as e:
                    context.log.error(f"Failed to send email to {recipient}: {e}")
        
        result = f"Sent {sent_count}/{len(alert_emails)} alert emails for AQI {aqi_value}"
        context.log.info(result)
        return result
        
    except FileNotFoundError as e:
        error_msg = f"File not found: {e}"
        context.log.error(error_msg)
        return error_msg
    except json.JSONDecodeError as e:
        error_msg = f"Invalid JSON in AQI data: {e}"
        context.log.error(error_msg)
        return error_msg
    except Exception as e:
        error_msg = f"Alert email failed: {e}"
        context.log.error(error_msg)
        return error_msg

@job
def mahidol_aqi_pipeline_v2_alert_1():
    """
    Mahidol AQI Alert Pipeline - Single step alert job.
    
    Pipeline ID: 6587093polakornming__RiskAlertPM25__mahidol_aqi_report_pipeline_alert.py
    Purpose: Send AQI-based email alerts using prepared Mahidol AQI data.
    """
    alert_email()

if __name__ == '__main__':
    # Execute the job locally for testing
    result = mahidol_aqi_pipeline_v2_alert_1.execute_in_process()
    print(f"Pipeline execution result: {result}")