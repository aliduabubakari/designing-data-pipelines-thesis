import json
import os
import smtplib
from datetime import datetime, timedelta
from email.mime.text import MIMEText

from airflow import DAG
from airflow.operators.python import PythonOperator

default_args = {
    "owner": "airflow",
    "start_date": datetime(2025, 3, 20),
    "catchup": False,
    "retries": 1,
    "retry_delay": timedelta(minutes=5),
}

with DAG(
    dag_id="mahidol_aqi_pipeline_v2_alert_1",
    default_args=default_args,
    schedule_interval=None,
    description="Send AQI-based email alerts using Mahidol AQI data",
    tags=["environmental_monitoring", "alerting"],
) as dag:

    def send_aqi_alert(**kwargs):
        aqi_data_path = "/opt/airflow/data/tmp_mahidol.json"
        email_list_path = "/opt/airflow/config/pm25_alert_emails.txt"
        config_path = "/opt/airflow/config/config.conf"

        # Read AQI data
        with open(aqi_data_path, "r", encoding="utf-8") as f:
            aqi_data = json.load(f)

        # Read email recipients
        with open(email_list_path, "r", encoding="utf-8") as f:
            recipients = [line.strip() for line in f if line.strip()]

        # Read configuration file
        config = {}
        if os.path.exists(config_path):
            with open(config_path, "r", encoding="utf-8") as f:
                for line in f:
                    line = line.strip()
                    if line and not line.startswith("#") and "=" in line:
                        key, value = line.split("=", 1)
                        config[key.strip()] = value.strip()

        # Parameters from pipeline description
        lat = "13.794606"
        lon = "100.327256"
        desc = "คณะสิ่ງแวดล้อมและทรัพยากรศาสตร์ มหาวิทยาลัยมหิดล"
        country = "Thailand"
        state = "Nakhon Pathom"
        city = "Salaya"

        # Construct email content
        subject = f"AQI Alert: PM2.5 in {city}, {state}"
        body = (
            f"Location: {desc}\n"
            f"Coordinates: {lat}, {lon}\n"
            f"Country: {country}, State: {state}, City: {city}\n\n"
            f"Current AQI Data:\n{json.dumps(aqi_data, indent=2, ensure_ascii=False)}\n\n"
            "Please review the reported PM2.5 levels and take appropriate action."
        )

        # Email configuration (credentials should be set via Airflow connections or environment variables)
        smtp_host = "smtp.gmail.com"
        smtp_port = 587
        sender_email = os.getenv("AIRFLOW_EMAIL_SENDER", "your_email@gmail.com")
        sender_password = os.getenv("AIRFLOW_EMAIL_PASSWORD", "your_app_password")

        msg = MIMEText(body, "plain", "utf-8")
        msg["Subject"] = subject
        msg["From"] = sender_email
        msg["To"] = ", ".join(recipients)

        try:
            with smtplib.SMTP(smtp_host, smtp_port) as server:
                server.starttls()
                server.login(sender_email, sender_password)
                server.sendmail(sender_email, recipients, msg.as_string())
            print(f"Alert email sent successfully to {recipients}")
        except Exception as e:
            print(f"Failed to send email: {e}")
            raise

    alert_email_task = PythonOperator(
        task_id="alert_email",
        python_callable=send_aqi_alert,
    )