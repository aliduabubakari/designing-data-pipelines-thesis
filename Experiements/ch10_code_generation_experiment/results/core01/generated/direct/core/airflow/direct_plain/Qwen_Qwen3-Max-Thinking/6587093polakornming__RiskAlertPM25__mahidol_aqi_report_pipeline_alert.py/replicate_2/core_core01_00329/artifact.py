from datetime import datetime
from airflow import DAG
from airflow.operators.python import PythonOperator
import smtplib
import json
import configparser
from email.mime.text import MIMEText
from email.mime.multipart import MIMEMultipart


def send_aqi_email_alert(**context):
    # Load AQI data
    with open('/opt/airflow/data/tmp_mahidol.json', 'r') as f:
        aqi_data = json.load(f)

    # Load email recipients
    with open('/opt/airflow/config/pm25_alert_emails.txt', 'r') as f:
        recipients = [line.strip() for line in f if line.strip()]

    # Load config
    config = configparser.ConfigParser()
    config.read('/opt/airflow/config/config.conf')

    # Assume email credentials are in config under [email] section
    smtp_user = config.get('email', 'smtp_user', fallback='your_email@gmail.com')
    smtp_password = config.get('email', 'smtp_password', fallback='your_password')

    # Extract AQI value (assuming structure like {"aqi": 150, ...})
    aqi_value = aqi_data.get('aqi', 0)
    if not isinstance(aqi_value, int):
        aqi_value = int(aqi_value)

    # Compose email
    subject = f"AQI Alert: {aqi_value} at Mahidol University"
    body = (
        f"Current AQI: {aqi_value}\n"
        f"Location: คณะสิ่งแวดล้อมและทรัพยากรศาสตร์ มหาวิทยาลัยมหิดล\n"
        f"Coordinates: 13.794606, 100.327256\n"
        f"Country: Thailand\n"
        f"State: Nakhon Pathom\n"
        f"City: Salaya\n"
    )

    msg = MIMEMultipart()
    msg['From'] = smtp_user
    msg['To'] = ', '.join(recipients)
    msg['Subject'] = subject
    msg.attach(MIMEText(body, 'plain'))

    # Send email
    with smtplib.SMTP('smtp.gmail.com', 587) as server:
        server.starttls()
        server.login(smtp_user, smtp_password)
        server.send_message(msg)


default_args = {
    'owner': 'polakornming',
    'start_date': datetime(2025, 3, 20),
    'retries': 1,
}

with DAG(
    dag_id='mahidol_aqi_pipeline_v2_alert_1',
    default_args=default_args,
    schedule_interval=None,
    catchup=False,
    description='Send AQI-based email alerts using Mahidol AQI data',
) as dag:

    alert_email = PythonOperator(
        task_id='alert_email',
        python_callable=send_aqi_email_alert,
    )