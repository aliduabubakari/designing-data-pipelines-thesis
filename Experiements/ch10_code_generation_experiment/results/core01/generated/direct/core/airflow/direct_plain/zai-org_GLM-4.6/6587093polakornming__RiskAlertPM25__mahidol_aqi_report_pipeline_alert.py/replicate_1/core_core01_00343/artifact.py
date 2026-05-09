from __future__ import annotations

import json
import smtplib
from datetime import datetime
from email.mime.text import MIMEText
from email.mime.multipart import MIMEMultipart

from airflow.models.dag import DAG
from airflow.operators.python import PythonOperator

default_args = {
    "owner": "airflow",
    "depends_on_past": False,
    "email_on_failure": False,
    "email_on_retry": False,
    "retries": 1,
    "retry_delay": 300,
}

def send_aqi_alert_email():
    """Send email alerts based on AQI values in the prepared Mahidol dataset."""
    
    # Configuration parameters
    params = {
        "LATITUDE": 13.794606,
        "LONGITUDE": 100.327256,
        "DESCRIPTION": "คณะสิ่งแวดล้อมและทรัพยากรศาสตร์ มหาวิทยาลัยมหิดล",
        "COUNTRY": "Thailand",
        "STATE": "Nakhon Pathom",
        "CITY": "Salaya"
    }
    
    # Read AQI data
    try:
        with open("/opt/airflow/data/tmp_mahidol.json", "r") as f:
            aqi_data = json.load(f)
    except FileNotFoundError:
        print("AQI data file not found")
        return
    
    # Read email recipients
    try:
        with open("/opt/airflow/config/pm25_alert_emails.txt", "r") as f:
            email_recipients = [line.strip() for line in f if line.strip()]
    except FileNotFoundError:
        print("Email recipients file not found")
        return
    
    # Read configuration
    try:
        with open("/opt/airflow/config/config.conf", "r") as f:
            config_lines = f.readlines()
            # Parse config for email credentials (assuming format: key=value)
            config = {}
            for line in config_lines:
                if "=" in line:
                    key, value = line.strip().split("=", 1)
                    config[key.strip()] = value.strip()
    except FileNotFoundError:
        print("Configuration file not found")
        return
    
    # Extract email credentials from config
    email_user = config.get("email_user", "")
    email_password = config.get("email_password", "")
    
    if not email_user or not email_password:
        print("Email credentials not found in config")
        return
    
    # Prepare email content
    subject = f"AQI Alert for {params['DESCRIPTION']}"
    
    # Create HTML email body
    html_body = f"""
    <html>
    <body>
        <h2>AQI Alert Report</h2>
        <p><strong>Location:</strong> {params['DESCRIPTION']}</p>
        <p><strong>Coordinates:</strong> {params['LATITUDE']}, {params['LONGITUDE']}</p>
        <p><strong>Address:</strong> {params['CITY']}, {params['STATE']}, {params['COUNTRY']}</p>
        
        <h3>Current AQI Data:</h3>
        <pre>{json.dumps(aqi_data, indent=2)}</pre>
        
        <p><em>This is an automated alert from the Mahidol AQI monitoring system.</em></p>
    </body>
    </html>
    """
    
    # Send email
    try:
        msg = MIMEMultipart()
        msg['From'] = email_user
        msg['To'] = ", ".join(email_recipients)
        msg['Subject'] = subject
        
        msg.attach(MIMEText(html_body, 'html'))
        
        # Connect to Gmail SMTP
        server = smtplib.SMTP('smtp.gmail.com', 587)
        server.starttls()
        server.login(email_user, email_password)
        
        # Send email
        server.send_message(msg)
        server.quit()
        
        print(f"Alert email sent successfully to {len(email_recipients)} recipients")
        
    except Exception as e:
        print(f"Failed to send email: {str(e)}")
        raise

with DAG(
    dag_id="mahidol_aqi_pipeline_v2_alert_1",
    default_args=default_args,
    description="Send AQI-based email alerts using previously prepared Mahidol AQI data",
    schedule_interval=None,
    start_date=datetime(2025, 3, 20),
    catchup=False,
    tags=["environmental_monitoring", "aqi", "alert"],
) as dag:
    
    alert_email_task = PythonOperator(
        task_id="alert_email",
        python_callable=send_aqi_alert_email,
    )