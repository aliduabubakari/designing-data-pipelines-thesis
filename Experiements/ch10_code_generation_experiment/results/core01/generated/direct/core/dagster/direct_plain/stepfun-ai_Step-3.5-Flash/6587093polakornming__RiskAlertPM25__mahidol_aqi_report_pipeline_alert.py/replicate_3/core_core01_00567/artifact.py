import json
import smtplib
import configparser
from email.mime.text import MIMEText
from email.mime.multipart import MIMEMultipart
from dagster import op, job, get_dagster_logger

logger = get_dagster_logger()


@op
def alert_email(context) -> str:
    """
    Send email alerts based on AQI values in the prepared Mahidol dataset.
    
    Reads AQI data from JSON file, recipient list from text file, and email configuration
    from config file, then sends alert emails via Gmail SMTP.
    """
    # Fixed location parameters from pipeline description
    LATITUDE = 13.794606
    LONGITUDE = 100.327256
    DESCRIPTION = "คณะสิ่งแวดล้อมและทรัพยากรศาสตร์ มหาวิทยาลัยมหิดล"
    COUNTRY = "Thailand"
    STATE = "Nakhon Pathom"
    CITY = "Salaya"
    
    # File paths (from pipeline description)
    aqi_data_path = "/opt/airflow/data/tmp_mahidol.json"
    recipients_path = "/opt/airflow/config/pm25_alert_emails.txt"
    config_path = "/opt/airflow/config/config.conf"
    
    try:
        # Read AQI data
        with open(aqi_data_path, 'r', encoding='utf-8') as f:
            aqi_data = json.load(f)
        
        # Extract AQI value - handle different possible structures
        aqi_value = None
        if isinstance(aqi_data, dict):
            # Try common keys
            for key in ['aqi', 'pm25', 'value', 'current_aqi']:
                if key in aqi_data:
                    aqi_value = aqi_data[key]
                    break
        elif isinstance(aqi_data, list) and len(aqi_data) > 0:
            # If it's a list, take first element
            first_item = aqi_data[0]
            if isinstance(first_item, dict):
                for key in ['aqi', 'pm25', 'value', 'current_aqi']:
                    if key in first_item:
                        aqi_value = first_item[key]
                        break
        
        if aqi_value is None:
            # Fallback: try to find any numeric value in the data
            def find_numeric(obj):
                if isinstance(obj, (int, float)):
                    return obj
                if isinstance(obj, dict):
                    for v in obj.values():
                        result = find_numeric(v)
                        if result is not None:
                            return result
                elif isinstance(obj, list):
                    for item in obj:
                        result = find_numeric(item)
                        if result is not None:
                            return result
                return None
            
            aqi_value = find_numeric(aqi_data)
        
        if aqi_value is None:
            raise ValueError("Could not extract AQI value from data file")
        
        aqi_value = float(aqi_value)
        
        # Read recipient emails
        with open(recipients_path, 'r', encoding='utf-8') as f:
            recipients = [line.strip() for line in f if line.strip() and not line.startswith('#')]
        
        if not recipients:
            raise ValueError("No recipient emails found in file")
        
        # Read email configuration
        config = configparser.ConfigParser()
        config.read(config_path, encoding='utf-8')
        
        smtp_server = config.get('email', 'smtp_server', fallback='smtp.gmail.com')
        smtp_port = config.getint('email', 'smtp_port', fallback=587)
        sender_email = config.get('email', 'sender_email')
        password = config.get('email', 'password')
        
        if not sender_email or not password:
            raise ValueError("Sender email and password must be configured in config.conf")
        
        # Create email message
        subject = f"Mahidol AQI Alert - Current AQI: {aqi_value:.1f}"
        
        body = f"""
        <html>
        <body>
            <h2>Mahidol AQI Alert</h2>
            <p><strong>Location Details:</strong></p>
            <ul>
                <li>Description: {DESCRIPTION}</li>
                <li>Coordinates: {LATITUDE}, {LONGITUDE}</li>
                <li>Country: {COUNTRY}</li>
                <li>State: {STATE}</li>
                <li>City: {CITY}</li>
            </ul>
            <p><strong>Current AQI Reading:</strong> {aqi_value:.1f}</p>
            <p>This alert was generated automatically by the Mahidol AQI monitoring system.</p>
        </body>
        </html>
        """
        
        msg = MIMEMultipart('alternative')
        msg['Subject'] = subject
        msg['From'] = sender_email
        msg['To'] = ', '.join(recipients)
        
        # Attach HTML body
        msg.attach(MIMEText(body, 'html', 'utf-8'))
        
        # Send email
        with smtplib.SMTP(smtp_server, smtp_port) as server:
            server.starttls()
            server.login(sender_email, password)
            server.send_message(msg)
        
        logger.info(f"Alert email sent to {len(recipients)} recipients. AQI: {aqi_value:.1f}")
        return f"Email alert sent to {len(recipients)} recipients with AQI {aqi_value:.1f}"
        
    except FileNotFoundError as e:
        logger.error(f"File not found: {e}")
        raise
    except json.JSONDecodeError as e:
        logger.error(f"Invalid JSON in AQI data file: {e}")
        raise
    except configparser.Error as e:
        logger.error(f"Configuration file error: {e}")
        raise
    except smtplib.SMTPException as e:
        logger.error(f"SMTP error: {e}")
        raise
    except Exception as e:
        logger.error(f"Unexpected error in alert_email: {e}")
        raise


@job
def mahidol_aqi_pipeline_v2_alert_1():
    """Mahidol AQI Alert Pipeline - Email notification job"""
    alert_email()


if __name__ == '__main__':
    mahidol_aqi_pipeline_v2_alert_1.execute_in_process()