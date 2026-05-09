from __future__ import annotations

import json
import os
import smtplib
from datetime import datetime
from email.mime.text import MIMEText
from email.mime.multipart import MIMEMultipart

from airflow.models.dag import DAG
from airflow.operators.python import PythonOperator
from airflow.utils.email import send_email

default_args = {
    "owner": "airflow",
    "depends_on_past": False,
    "start_date": datetime(2025, 3, 20),
    "email_on_failure": False,
    "email_on_retry": False,
    "retries": 1,
}

with DAG(
    dag_id="mahidol_aqi_pipeline_v2_alert_1",
    default_args=default_args,
    schedule_interval=None,
    catchup=False,
    tags=["environmental_monitoring", "aqi", "alert"],
    description="Send AQI-based email alerts using Mahidol AQI data",
) as dag:
    
    def send_aqi_alert_email(**context):
        """Send email alerts based on AQI values in the prepared Mahidol dataset."""
        
        # Parameters
        latitude = 13.794606
        longitude = 100.327256
        description = "คณะสิ่งแวดล้อมและทรัพยากรศาสตร์ มหาวิทยาลัยมหิดล"
        country = "Thailand"
        state = "Nakhon Pathom"
        city = "Salaya"
        
        # File paths
        data_file = "/opt/airflow/data/tmp_mahidol.json"
        emails_file = "/opt/airflow/config/pm25_alert_emails.txt"
        config_file = "/opt/airflow/config/config.conf"
        
        # Read AQI data
        try:
            with open(data_file, 'r') as f:
                aqi_data = json.load(f)
        except FileNotFoundError:
            print(f"AQI data file not found: {data_file}")
            return
        
        # Read email recipients
        try:
            with open(emails_file, 'r') as f:
                email_recipients = [line.strip() for line in f if line.strip()]
        except FileNotFoundError:
            print(f"Email recipients file not found: {emails_file}")
            return
        
        # Read configuration (if needed for email settings)
        email_config = {}
        try:
            with open(config_file, 'r') as f:
                for line in f:
                    if '=' in line:
                        key, value = line.strip().split('=', 1)
                        email_config[key] = value
        except FileNotFoundError:
            print(f"Config file not found: {config_file}")
        
        # Prepare email content
        subject = f"AQI Alert - {city}, {state}"
        
        # Create HTML email body
        html_body = f"""
        <html>
        <body>
            <h2>Air Quality Index Alert</h2>
            <p><strong>Location:</strong> {description}</p>
            <p><strong>Coordinates:</strong> {latitude}, {longitude}</p>
            <p><strong>Address:</strong> {city}, {state}, {country}</p>
            <hr>
            <h3>Current AQI Data:</h3>
            <pre>{json.dumps(aqi_data, indent=2)}</pre>
            <hr>
            <p><small>This alert was generated automatically by the Mahidol AQI Alert Pipeline.</small></p>
        </body>
        </html>
        """
        
        # Send email using Airflow's email utility
        try:
            send_email(
                to=email_recipients,
                subject=subject,
                html_content=html_body,
            )
            print(f"Alert email sent successfully to {len(email_recipients)} recipients")
        except Exception as e:
            print(f"Failed to send email: {str(e)}")
            # Fallback to direct SMTP if Airflow email is not configured
            try:
                smtp_host = email_config.get('smtp_host', 'smtp.gmail.com')
                smtp_port = int(email_config.get('smtp_port', 587))
                smtp_user = email_config.get('smtp_user')
                smtp_password = email_config.get('smtp_password')
                
                if smtp_user and smtp_password:
                    msg = MIMEMultipart('alternative')
                    msg['Subject'] = subject
                    msg['From'] = smtp_user
                    msg['To'] = ', '.join(email_recipients)
                    
                    html_part = MIMEText(html_body, 'html')
                    msg.attach(html_part)
                    
                    server = smtplib.SMTP(smtp_host, smtp_port)
                    server.starttls()
                    server.login(smtp_user, smtp_password)
                    server.send_message(msg)
                    server.quit()
                    print(f"Alert email sent via SMTP to {len(email_recipients)} recipients")
                else:
                    print("SMTP credentials not found in config")
            except Exception as smtp_e:
                print(f"SMTP fallback also failed: {str(smtp_e)}")
    
    alert_email = PythonOperator(
        task_id="alert_email",
        python_callable=send_aqi_alert_email,
    )