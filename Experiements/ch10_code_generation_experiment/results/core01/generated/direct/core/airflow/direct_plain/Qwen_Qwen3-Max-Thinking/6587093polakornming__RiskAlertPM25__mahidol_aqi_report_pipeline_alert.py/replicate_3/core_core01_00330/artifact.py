from datetime import datetime
from airflow import DAG
from airflow.operators.python import PythonOperator
import json
import smtplib
from email.mime.text import MIMEText
from configparser import ConfigParser


def alert_email(**context):
    # Load AQI data
    with open('/opt/airflow/data/tmp_mahidol.json', 'r') as f:
        aqi_data = json.load(f)

    # Load email recipients
    with open('/opt/airflow/config/pm25_alert_emails.txt', 'r') as f:
        recipients = [line.strip() for line in f if line.strip()]

    # Load config
    config = ConfigParser()
    config.read('/opt/airflow/config/config.conf')

    # Extract parameters
    latitude = "13.794606"
    longitude = "100.327256"
    description = "คณะสิ่งแวดล้อมและทรัพยากรศาสตร์ มหาวิทยาลัยมหิดล"
    country = "Thailand"
    state = "Nakhon Pathom"
    city = "Salaya"

    # Assume AQI value is in the JSON under key 'aqi'
    aqi_value = aqi_data.get('aqi')
    if aqi_value is None:
        raise ValueError("AQI value not found in tmp_mahidol.json")

    # Simple threshold logic (assumed threshold: 50)
    if aqi_value <= 50:
        # No alert needed
        return

    # Compose email
    subject = f"AQI Alert: {aqi_value} at {description}"
    body = (
        f"High AQI detected!\n\n"
        f"AQI: {aqi_value}\n"
        f"Location: {description}\n"
        f"Coordinates: {latitude}, {longitude}\n"
        f"Country: {country}\n"
        f"State: {state}\n"
        f"City: {city}\n\n"
        f"Please take necessary precautions."
    )

    # SMTP configuration (assumed to be in config.conf under [smtp])
    smtp_section = 'smtp'
    if not config.has_section(smtp_section):
        raise ValueError("SMTP configuration section [smtp] missing in config.conf")

    smtp_host = config.get(smtp_section, 'host', fallback='smtp.gmail.com')
    smtp_port = config.getint(smtp_section, 'port', fallback=587)
    smtp_user = config.get(smtp_section, 'user')
    smtp_password = config.get(smtp_section, 'password')

    # Send email
    msg = MIMEText(body)
    msg['Subject'] = subject
    msg['From'] = smtp_user
    msg['To'] = ', '.join(recipients)

    with smtplib.SMTP(smtp_host, smtp_port) as server:
        server.starttls()
        server.login(smtp_user, smtp_password)
        server.sendmail(smtp_user, recipients, msg.as_string())


default_args = {
    'owner': 'polakornming',
    'start_date': datetime(2025, 3, 20),
    'retries': 0,
}

with DAG(
    dag_id='mahidol_aqi_pipeline_v2_alert_1',
    default_args=default_args,
    schedule_interval=None,
    catchup=False,
    tags=['environmental_monitoring'],
) as dag:

    alert_email_task = PythonOperator(
        task_id='alert_email',
        python_callable=alert_email,
    )