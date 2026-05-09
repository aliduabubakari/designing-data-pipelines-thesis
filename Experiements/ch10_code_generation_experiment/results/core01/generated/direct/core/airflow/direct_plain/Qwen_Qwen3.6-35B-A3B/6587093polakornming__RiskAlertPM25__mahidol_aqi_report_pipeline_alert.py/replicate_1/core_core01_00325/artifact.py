from datetime import datetime, timedelta
import os
import json
import smtplib
import logging
from email.mime.text import MIMEText
from email.mime.multipart import MIMEMultipart

from airflow import DAG
from airflow.operators.python import PythonOperator

logger = logging.getLogger(__name__)

default_args = {
    'owner': 'airflow',
    'depends_on_past': False,
    'email_on_failure': False,
    'email_on_retry': False,
    'retries': 1,
    'retry_delay': timedelta(minutes=5),
}

AQI_DATA_PATH = '/opt/airflow/data/tmp_mahidol.json'
EMAIL_LIST_PATH = '/opt/airflow/config/pm25_alert_emails.txt'
CONFIG_PATH = '/opt/airflow/config/config.conf'
ALERT_THRESHOLD = 50  # Default PM2.5 threshold in µg/m³


def send_aqi_alert(**kwargs):
    """
    Reads prepared Mahidol AQI data, checks PM2.5 levels against a threshold,
    and sends an email alert if the threshold is exceeded.
    """
    # Read prepared AQI data
    with open(AQI_DATA_PATH, 'r', encoding='utf-8') as f:
        aqi_data = json.load(f)

    # Read recipient list
    with open(EMAIL_LIST_PATH, 'r', encoding='utf-8') as f:
        recipients = [line.strip() for line in f if line.strip()]

    # Read configuration file
    config = {}
    if os.path.exists(CONFIG_PATH):
        with open(CONFIG_PATH, 'r', encoding='utf-8') as f:
            for line in f:
                if '=' in line:
                    key, value = line.strip().split('=', 1)
                    config[key] = value

    # Extract parameters with safe defaults
    lat = config.get('LATITUDE', '13.794606')
    lon = config.get('LONGITUDE', '100.327256')
    desc = config.get('DESCRIPTION', 'คณะส่ิงแวดล้อมและทรัพยากรศาสตร์ มหาวิทยาลัยมหิดล')
    country = config.get('COUNTRY', 'Thailand')
    state = config.get('STATE', 'Nakhon Pathom')
    city = config.get('CITY', 'Salaya')

    # Extract PM2.5 values from JSON structure
    pm25_values = []
    if isinstance(aqi_data, list):
        for item in aqi_data:
            for k, v in item.items():
                if 'PM2.5' in k or 'pm25' in k:
                    try:
                        pm25_values.append(float(v))
                    except (ValueError, TypeError):
                        pass
    elif isinstance(aqi_data, dict):
        for k, v in aqi_data.items():
            if 'PM2.5' in k or 'pm25' in k:
                try:
                    pm25_values.append(float(v))
                except (ValueError, TypeError):
                    pass

    if not pm25_values:
        logger.info("No valid PM2.5 data found in the dataset.")
        return

    max_pm25 = max(pm25_values)
    if max_pm25 > ALERT_THRESHOLD:
        subject = f"AQI Alert: PM2.5 Level High in {city}, {country}"
        body = (
            f"Location: {desc}\n"
            f"Coordinates: {lat}, {lon}\n"
            f"City: {city}, State: {state}, Country: {country}\n"
            f"Current Max PM2.5: {max_pm25} µg/m³\n"
            f"Threshold: {ALERT_THRESHOLD} µg/m³\n"
            f"Please take necessary precautions."
        )

        # SMTP configuration via environment variables for security
        smtp_host = os.getenv('SMTP_HOST', 'smtp.gmail.com')
        smtp_port = int(os.getenv('SMTP_PORT', '587'))
        smtp_user = os.getenv('SMTP_USER', 'your_email@gmail.com')
        smtp_pass = os.getenv('SMTP_PASS', 'your_app_password')

        msg = MIMEMultipart()
        msg['From'] = smtp_user
        msg['To'] = ', '.join(recipients)
        msg['Subject'] = subject
        msg.attach(MIMEText(body, 'plain'))

        try:
            server = smtplib.SMTP(smtp_host, smtp_port)
            server.starttls()
            server.login(smtp_user, smtp_pass)
            server.sendmail(smtp_user, recipients, msg.as_string())
            server.quit()
            logger.info("Alert email sent successfully to %s", recipients)
        except Exception as e:
            logger.error("Failed to send email: %s", str(e))
            raise
    else:
        logger.info("PM2.5 level (%s) is below threshold (%s). No alert sent.", max_pm25, ALERT_THRESHOLD)


with DAG(
    dag_id='mahidol_aqi_pipeline_v2_alert_1',
    default_args=default_args,
    description='Send AQI-based email alerts using previously prepared Mahidol AQI data and local notification configuration.',
    schedule_interval=None,
    start_date=datetime(2025, 3, 20),
    catchup=False,
    tags=['environmental_monitoring', 'alerting']
) as dag:

    alert_email_task = PythonOperator(
        task_id='alert_email',
        python_callable=send_aqi_alert,
    )