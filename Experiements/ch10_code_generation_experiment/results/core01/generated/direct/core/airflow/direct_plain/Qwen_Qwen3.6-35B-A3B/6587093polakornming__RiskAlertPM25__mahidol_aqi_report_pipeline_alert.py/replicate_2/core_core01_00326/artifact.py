import os
import json
import smtplib
from email.mime.text import MIMEText
from email.mime.multipart import MIMEMultipart
from datetime import datetime
from airflow import DAG
from airflow.operators.python import PythonOperator

default_args = {
    "owner": "airflow",
    "start_date": datetime(2025, 3, 20),
    "catchup": False,
    "retries": 1,
    "retry_delay": 5,
}

def send_aqi_alert(**kwargs):
    aqi_data_path = "/opt/airflow/data/tmp_mahidol.json"
    email_list_path = "/opt/airflow/config/pm25_alert_emails.txt"
    config_path = "/opt/airflow/config/config.conf"

    with open(aqi_data_path, "r", encoding="utf-8") as f:
        aqi_data = json.load(f)

    with open(email_list_path, "r", encoding="utf-8") as f:
        recipients = [line.strip() for line in f if line.strip()]

    config = {}
    with open(config_path, "r", encoding="utf-8") as f:
        for line in f:
            line = line.strip()
            if line and not line.startswith("#") and "=" in line:
                key, value = line.split("=", 1)
                config[key.strip()] = value.strip()

    lat = "13.794606"
    lon = "100.327256"
    desc = "คณะสิ่ງแวดล้อมและทรัพยากรศาสตร์ มหาวิทยาลัยมหิดล"
    country = "Thailand"
    state = "Nakhon Pathom"
    city = "Salaya"

    pm25_value = aqi_data.get("pm25", aqi_data.get("value", "N/A"))

    smtp_server = "smtp.gmail.com"
    smtp_port = 587
    sender_email = os.getenv("GMAIL_SENDER_EMAIL", "sender@example.com")
    sender_password = os.getenv("GMAIL_APP_PASSWORD", "your_app_password")

    subject = f"AQI Alert: PM2.5 = {pm25_value} in {city}, {country}"
    body = (
        f"Location: {desc}\n"
        f"Coordinates: {lat}, {lon}\n"
        f"Region: {state}, {city}, {country}\n"
        f"Current PM2.5: {pm25_value}\n"
        f"Data Source: Mahidol AQI Report\n"
        f"Note: Alert thresholds and credentials are configured via environment variables or config files."
    )

    msg = MIMEMultipart()
    msg["From"] = sender_email
    msg["To"] = ", ".join(recipients)
    msg["Subject"] = subject
    msg.attach(MIMEText(body, "plain"))

    try:
        with smtplib.SMTP(smtp_server, smtp_port) as server:
            server.starttls()
            server.login(sender_email, sender_password)
            server.sendmail(sender_email, recipients, msg.as_string())
        print(f"Alert email sent successfully to {recipients}")
    except Exception as e:
        print(f"Failed to send email: {e}")
        raise

with DAG(
    dag_id="mahidol_aqi_pipeline_v2_alert_1",
    default_args=default_args,
    schedule_interval=None,
    catchup=False,
    tags=["environmental_monitoring", "alerting"],
) as dag:

    alert_email_task = PythonOperator(
        task_id="alert_email",
        python_callable=send_aqi_alert,
    )