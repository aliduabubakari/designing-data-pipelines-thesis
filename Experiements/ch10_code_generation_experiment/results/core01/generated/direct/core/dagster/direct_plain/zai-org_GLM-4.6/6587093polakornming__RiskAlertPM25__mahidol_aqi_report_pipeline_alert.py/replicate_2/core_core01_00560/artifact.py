import os
import json
import smtplib
from email.mime.text import MIMEText
from email.mime.multipart import MIMEMultipart
from typing import Dict, Any

from dagster import op, job, In, Out


@op(
    out=Out(str),
    required_resource_keys={"file_manager"},
)
def alert_email(context) -> str:
    """
    Send email alerts based on AQI values in the prepared Mahidol dataset.
    
    Reads AQI data from JSON file and sends email alerts to configured recipients
    when AQI exceeds threshold.
    """
    # Configuration constants
    LATITUDE = 13.794606
    LONGITUDE = 100.327256
    DESCRIPTION = "คณะสิ่งแวดล้อมและทรัพยากรศาสตร์ มหาวิทยาลัยมหิดล"
    COUNTRY = "Thailand"
    STATE = "Nakhon Pathom"
    CITY = "Salaya"
    
    # File paths
    data_file = "/opt/airflow/data/tmp_mahidol.json"
    emails_file = "/opt/airflow/config/pm25_alert_emails.txt"
    config_file = "/opt/airflow/config/config.conf"
    
    # Default AQI threshold for alerts (PM2.5)
    AQI_THRESHOLD = 35.0  # WHO guideline for PM2.5
    
    try:
        # Read AQI data
        context.log.info(f"Reading AQI data from {data_file}")
        with open(data_file, 'r', encoding='utf-8') as f:
            aqi_data = json.load(f)
        
        # Read email recipients
        context.log.info(f"Reading email recipients from {emails_file}")
        with open(emails_file, 'r', encoding='utf-8') as f:
            email_recipients = [line.strip() for line in f if line.strip()]
        
        # Read configuration (if exists)
        smtp_config = {
            'host': 'smtp.gmail.com',
            'port': 587,
            'username': os.getenv('SMTP_USERNAME', ''),
            'password': os.getenv('SMTP_PASSWORD', ''),
        }
        
        if os.path.exists(config_file):
            context.log.info(f"Reading configuration from {config_file}")
            with open(config_file, 'r', encoding='utf-8') as f:
                for line in f:
                    if '=' in line:
                        key, value = line.strip().split('=', 1)
                        if key.strip().lower() == 'smtp_username':
                            smtp_config['username'] = value.strip()
                        elif key.strip().lower() == 'smtp_password':
                            smtp_config['password'] = value.strip()
        
        # Check AQI values and determine if alert is needed
        alert_needed = False
        pm25_value = 0.0
        
        if isinstance(aqi_data, dict):
            # Try to extract PM2.5 value from common keys
            pm25_value = float(aqi_data.get('pm25', aqi_data.get('PM2.5', 0)))
            alert_needed = pm25_value > AQI_THRESHOLD
        elif isinstance(aqi_data, list) and aqi_data:
            # If it's a list, take the first item or average
            first_item = aqi_data[0] if isinstance(aqi_data[0], dict) else {}
            pm25_value = float(first_item.get('pm25', first_item.get('PM2.5', 0)))
            alert_needed = pm25_value > AQI_THRESHOLD
        
        context.log.info(f"PM2.5 value: {pm25_value}, Threshold: {AQI_THRESHOLD}")
        
        if not alert_needed:
            context.log.info("AQI is within safe limits. No alert sent.")
            return "no_alert_sent"
        
        # Send email alert
        context.log.info(f"Sending alert to {len(email_recipients)} recipients")
        
        # Create email message
        msg = MIMEMultipart()
        msg['From'] = smtp_config['username']
        msg['To'] = ', '.join(email_recipients)
        msg['Subject'] = f"🚨 AQI Alert: High PM2.5 Detected - {CITY}, {STATE}"
        
        # Email body
        body = f"""
        Air Quality Alert - {DESCRIPTION}
        
        Location: {CITY}, {STATE}, {COUNTRY}
        Coordinates: {LATITUDE}, {LONGITUDE}
        
        PM2.5 Level: {pm25_value} μg/m³
        Safe Threshold: {AQI_THRESHOLD} μg/m³
        
        Current PM2.5 level exceeds the recommended safe limit.
        
        Please take necessary precautions:
        - Limit outdoor activities
        - Use air purifiers indoors
        - Wear N95 masks if going outside
        - Keep windows closed
        
        This is an automated alert from the Mahidol AQI Monitoring System.
        """
        
        msg.attach(MIMEText(body, 'plain', 'utf-8'))
        
        # Send email
        with smtplib.SMTP(smtp_config['host'], smtp_config['port']) as server:
            server.starttls()
            server.login(smtp_config['username'], smtp_config['password'])
            server.send_message(msg)
        
        context.log.info("Alert email sent successfully")
        return "alert_sent"
        
    except FileNotFoundError as e:
        context.log.error(f"File not found: {e}")
        raise
    except Exception as e:
        context.log.error(f"Failed to send alert email: {e}")
        raise


@job(
    name="mahidol_aqi_pipeline_v2_alert_1",
    description="Send AQI-based email alerts using Mahidol AQI data",
)
def mahidol_aqi_alert_job():
    """
    Mahidol AQI Alert Pipeline
    
    Sends email alerts when PM2.5 levels exceed safe thresholds
    based on data from Mahidol University's environmental monitoring.
    """
    alert_email()


if __name__ == "__main__":
    result = mahidol_aqi_alert_job.execute_in_process()
    print(f"Job execution result: {result.success}")