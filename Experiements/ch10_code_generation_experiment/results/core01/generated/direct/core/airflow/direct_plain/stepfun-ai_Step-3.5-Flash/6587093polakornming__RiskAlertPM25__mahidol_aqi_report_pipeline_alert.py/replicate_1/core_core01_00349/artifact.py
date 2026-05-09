from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.utils.dates import days_ago
from airflow.configuration import conf
import json
import configparser
import smtplib
from email.mime.text import MIMEText
import logging
import os

default_args = {
    'owner': 'airflow',
    'depends_on_past': False,
    'retries': 1,
    'retry_delay': 300,
}

def send_alert_email():
    logger = logging.getLogger(__name__)
    
    # File paths
    json_path = '/opt/airflow/data/tmp_mahidol.json'
    emails_path = '/opt/airflow/config/pm25_alert_emails.txt'
    config_path = '/opt/airflow/config/config.conf'
    
    # Location parameters
    LATITUDE = 13.794606
    LONGITUDE = 100.327256
    DESCRIPTION = "คณะสิ่งแวดล้อมและทรัพยากรศาสตร์ มหาวิทยาลัยมหิดล"
    COUNTRY = "Thailand"
    STATE = "Nakhon Pathom"
    CITY = "Salaya"
    
    try:
        # Read AQI data
        with open(json_path, 'r') as f:
            aqi_data = json.load(f)
        aqi_value = aqi_data.get('aqi')
        if aqi_value is None:
            logger.warning("No 'aqi' field found in JSON data")
            return
            
        # Read alert configuration
        config = configparser.ConfigParser()
        config.read(config_path)
        alert_threshold = config.getfloat('alert', 'threshold', fallback=50)
        
        # Check if alert should be sent
        if aqi_value <= alert_threshold:
            logger.info(f"AQI {aqi_value} below threshold {alert_threshold}. No alert sent.")
            return
            
        # Read recipient emails
        with open(emails_path, 'r') as f:
            recipients = [line.strip() for line in f if line.strip() and not line.startswith('#')]
            
        if not recipients:
            logger.warning("No recipient emails found in alert list")
            return
            
        # Get SMTP configuration
        smtp_host = conf.get('smtp', 'smtp_host', fallback='smtp.gmail.com')
        smtp_port = conf.getint('smtp', 'smtp_port', fallback=587)
        smtp_user = conf.get('smtp', 'smtp_user')
        smtp_password = conf.get('smtp', 'smtp_password')
        from_email = conf.get('smtp', 'from_email', fallback=smtp_user)
        
        # Prepare email
        subject = f"AQI Alert - Mahidol University (AQI: {aqi_value})"
        body = f"""
        AQI Alert Notification
        
        Location: {DESCRIPTION}
        Coordinates: {LATITUDE}, {LONGITUDE}
        Country: {COUNTRY}
        State/Province: {STATE}
        City: {CITY}
        
        Current AQI Value: {aqi_value}
        Alert Threshold: {alert_threshold}
        
        This is an automated alert from the Mahidol AQI monitoring system.
        """
        
        msg = MIMEText(body, 'plain', 'utf-8')
        msg['Subject'] = subject
        msg['From'] = from_email
        msg['To'] = ', '.join(recipients)
        
        # Send email
        with smtplib.SMTP(smtp_host, smtp_port) as server:
            server.starttls()
            server.login(smtp_user, smtp_password)
            server.sendmail(from_email, recipients, msg.as_string())
            
        logger.info(f"AQI alert email sent to {len(recipients)} recipients")
        
    except FileNotFoundError as e:
        logger.error(f"Required file not found: {e}")
        raise
    except json.JSONDecodeError as e:
        logger.error(f"Invalid JSON in {json_path}: {e}")
        raise
    except (configparser.NoSectionError, configparser.NoOptionError) as e:
        logger.error(f"Configuration error: {e}")
        raise
    except smtplib.SMTPException as e:
        logger.error(f"SMTP error: {e}")
        raise
    except Exception as e:
        logger.error(f"Unexpected error in alert_email: {e}")
        raise

with DAG(
    'mahidol_aqi_pipeline_v2_alert_1',
    default_args=default_args,
    description='Mahidol AQI Alert Pipeline',
    schedule_interval=None,
    start_date=days_ago(1),
    catchup=False,
    tags=['environmental_monitoring', 'alert'],
) as dag:
    
    alert_email = PythonOperator(
        task_id='alert_email',
        python_callable=send_alert_email,
    )