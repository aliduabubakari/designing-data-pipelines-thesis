"""
Mahidol AQI Alert Pipeline

Pipeline ID: 6587093polakornming__RiskAlertPM25__mahidol_aqi_report_pipeline_alert.py
Name: mahidol_aqi_pipeline_v2_alert_1
Purpose: Send AQI-based email alerts using previously prepared Mahidol AQI data
         and local notification configuration.
"""

from datetime import datetime, timedelta
import json
import os
import smtplib
from email.mime.text import MIMEText
from email.mime.multipart import MIMEMultipart

from airflow import DAG
from airflow.operators.python import PythonOperator


# Default arguments for the DAG
default_args = {
    'owner': 'airflow',
    'depends_on_past': False,
    'email_on_failure': False,
    'email_on_retry': False,
    'retries': 1,
    'retry_delay': timedelta(minutes=5),
}

# Configuration parameters
LATITUDE = 13.794606
LONGITUDE = 100.327256
DESCRIPTION = "คณะสิ่งแวดล้อมและทรัพยากรศาสตร์ มหาวิทยาลัยมหิดล"
COUNTRY = "Thailand"
STATE = "Nakhon Pathom"
CITY = "Salaya"

# File paths
AQI_DATA_FILE = "/opt/airflow/data/tmp_mahidol.json"
EMAIL_RECIPIENTS_FILE = "/opt/airflow/config/pm25_alert_emails.txt"
CONFIG_FILE = "/opt/airflow/config/config.conf"


def send_aqi_alert_email(**context):
    """
    Send email alerts based on AQI values in the prepared Mahidol dataset.

    Reads AQI data from JSON file, email recipients from config file,
    and sends alert emails based on AQI thresholds.
    """
    # Read AQI data
    aqi_data = {}
    if os.path.exists(AQI_DATA_FILE):
        with open(AQI_DATA_FILE, 'r', encoding='utf-8') as f:
            aqi_data = json.load(f)
    else:
        raise FileNotFoundError(f"AQI data file not found: {AQI_DATA_FILE}")

    # Read email recipients
    recipients = []
    if os.path.exists(EMAIL_RECIPIENTS_FILE):
        with open(EMAIL_RECIPIENTS_FILE, 'r', encoding='utf-8') as f:
            recipients = [line.strip() for line in f if line.strip()]
    else:
        print(f"Warning: Email recipients file not found: {EMAIL_RECIPIENTS_FILE}")

    # Read config file for SMTP settings
    smtp_config = {}
    if os.path.exists(CONFIG_FILE):
        with open(CONFIG_FILE, 'r', encoding='utf-8') as f:
            for line in f:
                line = line.strip()
                if '=' in line and not line.startswith('#'):
                    key, value = line.split('=', 1)
                    smtp_config[key.strip()] = value.strip()

    # Extract AQI and PM2.5 values from data
    aqi_value = aqi_data.get('aqi', aqi_data.get('pm25_aqi', 0))
    pm25_value = aqi_data.get('pm25', aqi_data.get('pm25_value', 0))
    timestamp = aqi_data.get('timestamp', aqi_data.get('datetime', datetime.now().isoformat()))

    # Determine alert level based on AQI value
    if aqi_value <= 50:
        alert_level = "Good"
        health_advice = "Air quality is satisfactory. Enjoy outdoor activities."
    elif aqi_value <= 100:
        alert_level = "Moderate"
        health_advice = "Air quality is acceptable. Sensitive individuals should limit prolonged outdoor exertion."
    elif aqi_value <= 150:
        alert_level = "Unhealthy for Sensitive Groups"
        health_advice = "Unhealthy for sensitive groups. People with respiratory or heart conditions should reduce outdoor activities."
    elif aqi_value <= 200:
        alert_level = "Unhealthy"
        health_advice = "Unhealthy. Everyone should reduce prolonged outdoor activities."
    elif aqi_value <= 300:
        alert_level = "Very Unhealthy"
        health_advice = "Very Unhealthy. Everyone should avoid outdoor activities."
    else:
        alert_level = "Hazardous"
        health_advice = "Hazardous. Everyone should avoid all outdoor activities."

    # Prepare email subject and body
    subject = f"AQI Alert - {alert_level} (AQI: {aqi_value}) - {CITY}, {STATE}, {COUNTRY}"

    body = f"""
Mahidol AQI Alert Notification
==============================

Location Information:
- Description: {DESCRIPTION}
- City: {CITY}
- State/Province: {STATE}
- Country: {COUNTRY}
- Coordinates: Latitude {LATITUDE}, Longitude {LONGITUDE}

Air Quality Status:
- AQI Value: {aqi_value}
- PM2.5 Concentration: {pm25_value} μg/m³
- Alert Level: {alert_level}
- Data Timestamp: {timestamp}

Health Recommendations:
{health_advice}

Report generated: {datetime.now().strftime('%Y-%m-%d %H:%M:%S')}
Data source: Mahidol AQI Report System

This is an automated alert from the Mahidol AQI Monitoring System.
"""

    # SMTP configuration
    smtp_host = smtp_config.get('smtp_host', 'smtp.gmail.com')
    smtp_port = int(smtp_config.get('smtp_port', 587))
    smtp_user = smtp_config.get('smtp_user', smtp_config.get('email_user', ''))
    smtp_password = smtp_config.get('smtp_password', smtp_config.get('email_password', ''))
    sender_email = smtp_config.get('sender_email', smtp_config.get('email_sender', smtp_user))

    if not recipients:
        print("No email recipients configured. Skipping email notification.")
        return {'status': 'skipped', 'reason': 'no_recipients'}

    # Send email to each recipient
    sent_count = 0
    errors = []

    for recipient in recipients:
        try:
            msg = MIMEMultipart()
            msg['From'] = sender_email
            msg['To'] = recipient
            msg['Subject'] = subject
            msg.attach(MIMEText(body, 'plain', 'utf-8'))

            with smtplib.SMTP(smtp_host, smtp_port) as server:
                server.starttls()
                if smtp_user and smtp_password:
                    server.login(smtp_user, smtp_password)
                server.sendmail(sender_email, recipient, msg.as_string())

            sent_count += 1
            print(f"Email alert sent successfully to {recipient}")

        except Exception as e:
            error_msg = f"Failed to send email to {recipient}: {str(e)}"
            print(error_msg)
            errors.append(error_msg)

    # Log summary
    print(f"Email alert summary: {sent_count}/{len(recipients)} sent successfully")
    print(f"AQI: {aqi_value}, PM2.5: {pm25_value}, Level: {alert_level}")

    if errors:
        return {
            'status': 'partial_success' if sent_count > 0 else 'failed',
            'sent_count': sent_count,
            'total_recipients': len(recipients),
            'errors': errors
        }

    return {
        'status': 'success',
        'sent_count': sent_count,
        'total_recipients': len(recipients),
        'aqi_value': aqi_value,
        'pm25_value': pm25_value,
        'alert_level': alert_level
    }


# Define the DAG
with DAG(
    dag_id='mahidol_aqi_pipeline_v2_alert_1',
    default_args=default_args,
    description='Send AQI-based email alerts using previously prepared Mahidol AQI data',
    schedule_interval=None,
    start_date=datetime(2025, 3, 20),
    catchup=False,
    tags=['environmental_monitoring', 'aqi', 'alert', 'mahidol', 'pm25'],
) as dag:

    # Alert email task
    alert_email = PythonOperator(
        task_id='alert_email',
        python_callable=send_aqi_alert_email,
        docstring="""
        Send email alerts based on AQI values in the prepared Mahidol dataset.

        Inputs:
        - /opt/airflow/data/tmp_mahidol.json (AQI data)
        - /opt/airflow/config/pm25_alert_emails.txt (email recipients)
        - /opt/airflow/config/config.conf (SMTP configuration)

        Outputs:
        - Email notifications to configured recipients
        """,
    )