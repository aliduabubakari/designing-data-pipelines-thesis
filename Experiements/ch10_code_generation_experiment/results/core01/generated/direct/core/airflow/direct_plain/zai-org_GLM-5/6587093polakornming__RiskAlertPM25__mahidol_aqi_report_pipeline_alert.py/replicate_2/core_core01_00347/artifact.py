"""
Mahidol AQI Alert Pipeline

Pipeline ID: 6587093polakornming__RiskAlertPM25__mahidol_aqi_report_pipeline_alert.py
Name: mahidol_aqi_pipeline_v2_alert_1
Purpose: Send AQI-based email alerts using previously prepared Mahidol AQI data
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

# Configuration constants
LATITUDE = 13.794606
LONGITUDE = 100.327256
DESCRIPTION = "คณะสิ่งแวดล้อมและทรัพยากรศาสตร์ มหาวิทยาลัยมหิดล"
COUNTRY = "Thailand"
STATE = "Nakhon Pathom"
CITY = "Salaya"

# File paths
DATA_FILE = "/opt/airflow/data/tmp_mahidol.json"
EMAIL_LIST_FILE = "/opt/airflow/config/pm25_alert_emails.txt"
CONFIG_FILE = "/opt/airflow/config/config.conf"


def send_aqi_alert_email(**context):
    """
    Send email alerts based on AQI values in the prepared Mahidol dataset.
    Reads AQI data, recipient list, and configuration to send alerts.
    """
    # Read AQI data from JSON file
    try:
        with open(DATA_FILE, 'r', encoding='utf-8') as f:
            aqi_data = json.load(f)
    except FileNotFoundError:
        raise FileNotFoundError(f"AQI data file not found: {DATA_FILE}")
    except json.JSONDecodeError as e:
        raise ValueError(f"Invalid JSON in AQI data file: {e}")

    # Read email recipient list
    try:
        with open(EMAIL_LIST_FILE, 'r', encoding='utf-8') as f:
            recipients = [line.strip() for line in f if line.strip()]
    except FileNotFoundError:
        raise FileNotFoundError(f"Email list file not found: {EMAIL_LIST_FILE}")

    # Read configuration file
    config = {}
    try:
        with open(CONFIG_FILE, 'r', encoding='utf-8') as f:
            for line in f:
                line = line.strip()
                if line and not line.startswith('#') and '=' in line:
                    key, value = line.split('=', 1)
                    config[key.strip()] = value.strip()
    except FileNotFoundError:
        # Use default configuration if file not found
        pass

    # Extract AQI value from data
    aqi_value = aqi_data.get('aqi', aqi_data.get('pm25_aqi', 0))
    pm25_value = aqi_data.get('pm25', aqi_data.get('pm2_5', 0))

    # Determine alert level based on AQI value
    if aqi_value <= 50:
        alert_level = "Good"
        health_advice = "Air quality is satisfactory, and air pollution poses little or no risk."
    elif aqi_value <= 100:
        alert_level = "Moderate"
        health_advice = "Acceptable air quality; some pollutants may be a concern for sensitive individuals."
    elif aqi_value <= 150:
        alert_level = "Unhealthy for Sensitive Groups"
        health_advice = "Members of sensitive groups may experience health effects."
    elif aqi_value <= 200:
        alert_level = "Unhealthy"
        health_advice = "Everyone may begin to experience health effects."
    elif aqi_value <= 300:
        alert_level = "Very Unhealthy"
        health_advice = "Health alert: everyone may experience more serious health effects."
    else:
        alert_level = "Hazardous"
        health_advice = "Health warning: emergency conditions. Everyone is more likely to be affected."

    # Get SMTP configuration from config or use defaults
    smtp_host = config.get('smtp_host', 'smtp.gmail.com')
    smtp_port = int(config.get('smtp_port', 587))
    smtp_user = config.get('smtp_user', os.environ.get('SMTP_USER', ''))
    smtp_password = config.get('smtp_password', os.environ.get('SMTP_PASSWORD', ''))
    sender_email = config.get('sender_email', smtp_user)

    # Compose email subject and body
    subject = f"AQI Alert - {alert_level} (AQI: {aqi_value}) - {CITY}, {STATE}, {COUNTRY}"

    body = f"""
Mahidol University AQI Alert Report
===================================

Location Information:
- Description: {DESCRIPTION}
- City: {CITY}
- State/Province: {STATE}
- Country: {COUNTRY}
- Coordinates: {LATITUDE}, {LONGITUDE}

Air Quality Status:
- AQI Value: {aqi_value}
- PM2.5 Value: {pm25_value} μg/m³
- Alert Level: {alert_level}

Health Advisory:
{health_advice}

Report generated at: {datetime.now().strftime('%Y-%m-%d %H:%M:%S')}

---
This is an automated alert from Mahidol University AQI Monitoring System.
"""

    # Check for recipients
    if not recipients:
        print("No recipients found in email list file.")
        return "No recipients configured"

    # Check for SMTP credentials
    if not smtp_user or not smtp_password:
        print("SMTP credentials not configured. Logging alert instead of sending email.")
        print(f"Subject: {subject}")
        print(f"Body:\n{body}")
        return "Alert logged (SMTP not configured)"

    # Send email to each recipient
    try:
        with smtplib.SMTP(smtp_host, smtp_port) as server:
            server.starttls()
            server.login(smtp_user, smtp_password)

            for recipient in recipients:
                msg = MIMEMultipart()
                msg['From'] = sender_email
                msg['To'] = recipient
                msg['Subject'] = subject
                msg.attach(MIMEText(body, 'plain', 'utf-8'))

                server.sendmail(sender_email, recipient, msg.as_string())
                print(f"Alert email sent to: {recipient}")

    except Exception as e:
        raise RuntimeError(f"Failed to send email alerts: {e}")

    return f"Successfully sent AQI alerts to {len(recipients)} recipients"


# Define the DAG
with DAG(
    dag_id='mahidol_aqi_pipeline_v2_alert_1',
    default_args=default_args,
    description='Send AQI-based email alerts using previously prepared Mahidol AQI data',
    schedule_interval=None,
    start_date=datetime(2025, 3, 20),
    catchup=False,
    tags=['environmental_monitoring', 'aqi', 'mahidol', 'alert'],
) as dag:

    # Alert email task
    alert_email = PythonOperator(
        task_id='alert_email',
        python_callable=send_aqi_alert_email,
        doc="""
        Send email alerts based on AQI values in the prepared Mahidol dataset.
        
        Reads from:
        - /opt/airflow/data/tmp_mahidol.json (AQI data)
        - /opt/airflow/config/pm25_alert_emails.txt (recipient list)
        - /opt/airflow/config/config.conf (configuration)
        
        Outputs: email_alert notification
        """,
    )