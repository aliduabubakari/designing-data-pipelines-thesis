from datetime import datetime
from airflow import DAG
from airflow.operators.python import PythonOperator
import smtplib
from email.mime.text import MIMEText
from email.mime.multipart import MIMEMultipart
import json
import configparser
import os

# Default arguments for the DAG
default_args = {
    'owner': 'airflow',
    'start_date': datetime(2025, 3, 20),
    'retries': 0,
}

def send_aqi_email_alert(**context):
    """
    Sends an email alert based on AQI data from a JSON file.
    Uses email list from pm25_alert_emails.txt and SMTP config from config.conf.
    """
    # File paths
    data_file = '/opt/airflow/data/tmp_mahidol.json'
    email_list_file = '/opt/airflow/config/pm25_alert_emails.txt'
    config_file = '/opt/airflow/config/config.conf'

    # Parameters
    location_params = {
        'latitude': '13.794606',
        'longitude': '100.327256',
        'description': 'คณะสิ่งแวดล้อมและทรัพยากรศาสตร์ มหาวิทยาลัยมหิดล',
        'country': 'Thailand',
        'state': 'Nakhon Pathom',
        'city': 'Salaya'
    }

    # Load AQI data
    if not os.path.exists(data_file):
        raise FileNotFoundError(f"Data file not found: {data_file}")
    with open(data_file, 'r', encoding='utf-8') as f:
        aqi_data = json.load(f)

    # Load email recipients
    if not os.path.exists(email_list_file):
        raise FileNotFoundError(f"Email list file not found: {email_list_file}")
    with open(email_list_file, 'r') as f:
        recipients = [line.strip() for line in f if line.strip()]

    if not recipients:
        raise ValueError("No email recipients found.")

    # Load SMTP config
    if not os.path.exists(config_file):
        raise FileNotFoundError(f"Config file not found: {config_file}")
    config = configparser.ConfigParser()
    config.read(config_file)

    smtp_host = config.get('smtp', 'host', fallback='smtp.gmail.com')
    smtp_port = config.getint('smtp', 'port', fallback=587)
    smtp_user = config.get('smtp', 'user')
    smtp_password = config.get('smtp', 'password')

    # Compose email
    subject = "AQI Alert: High PM2.5 Levels Detected"
    body = (
        f"Alert from {location_params['description']} ({location_params['city']}, "
        f"{location_params['state']}, {location_params['country']})\n\n"
        f"Current AQI data:\n{json.dumps(aqi_data, indent=2, ensure_ascii=False)}\n\n"
        f"Location: {location_params['latitude']}, {location_params['longitude']}"
    )

    msg = MIMEMultipart()
    msg['From'] = smtp_user
    msg['To'] = ", ".join(recipients)
    msg['Subject'] = subject
    msg.attach(MIMEText(body, 'plain', 'utf-8'))

    # Send email
    try:
        server = smtplib.SMTP(smtp_host, smtp_port)
        server.starttls()
        server.login(smtp_user, smtp_password)
        server.sendmail(smtp_user, recipients, msg.as_string())
        server.quit()
    except Exception as e:
        raise RuntimeError(f"Failed to send email: {e}")

# Define the DAG
with DAG(
    dag_id='mahidol_aqi_pipeline_v2_alert_1',
    default_args=default_args,
    schedule_interval=None,
    catchup=False,
    description='Send AQI-based email alerts using Mahidol AQI data',
    tags=['environmental_monitoring'],
) as dag:

    alert_email = PythonOperator(
        task_id='alert_email',
        python_callable=send_aqi_email_alert,
        provide_context=True,
    )