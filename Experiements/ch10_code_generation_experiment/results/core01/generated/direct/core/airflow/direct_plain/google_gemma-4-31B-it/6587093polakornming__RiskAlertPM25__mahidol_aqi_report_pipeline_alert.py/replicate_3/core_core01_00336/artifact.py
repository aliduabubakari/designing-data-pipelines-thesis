from datetime import datetime
import json
import smtplib
from email.mime.text import MIMEText
from email.mime.multipart import MIMEMultipart

from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.models import Variable

def send_aqi_alerts(**kwargs):
    """
    Reads AQI data and recipient list to send email alerts.
    """
    # File paths as defined in pipeline description
    DATA_FILE = '/opt/airflow/data/tmp_mahidol.json'
    EMAILS_FILE = '/opt/airflow/config/pm25_alert_emails.txt'
    CONFIG_FILE = '/opt/airflow/config/config.conf'
    
    # Parameters provided in pipeline description
    params = {
        'LATITUDE': '13.794606',
        'LONGITUDE': '100.327256',
        'DESCRIPTION': 'คณะสิ่งแวดล้อมและทรัพยากรศาสตร์ มหาวิทยาลัยมหิดล',
        'COUNTRY': 'Thailand',
        'STATE': 'Nakhon Pathom',
        'CITY': 'Salaya'
    }

    try:
        # Load AQI Data
        with open(DATA_FILE, 'r', encoding='utf-8') as f:
            aqi_data = json.load(f)
        
        # Load Email Recipients
        with open(EMAILS_FILE, 'r', encoding='utf-8') as f:
            recipients = [line.strip() for line in f if line.strip()]
        
        # Load Config (Assuming key=value format)
        config = {}
        with open(CONFIG_FILE, 'r', encoding='utf-8') as f:
            for line in f:
                if '=' in line:
                    k, v = line.strip().split('=', 1)
                    config[k] = v

        # Logic to determine if alert is needed (Simplified for implementation)
        # In a real scenario, we would check aqi_data against a threshold from config
        current_aqi = aqi_data.get('aqi', 'Unknown')
        
        # Email Configuration (Using Airflow Variables for security)
        smtp_server = "smtp.gmail.com"
        smtp_port = 587
        sender_email = Variable.get("aqi_alert_sender_email", default_var="alerts@example.com")
        sender_password = Variable.get("aqi_alert_sender_password", default_var="password")

        # Construct Email
        subject = f"AQI Alert: {params['CITY']}, {params['COUNTRY']}"
        body = (
            f"AQI Alert Notification\n"
            f"-----------------------\n"
            f"Location: {params['DESCRIPTION']}\n"
            f"City: {params['CITY']}, {params['STATE']}\n"
            f"Coordinates: {params['LATITUDE']}, {params['LONGITUDE']}\n"
            f"Current AQI Value: {current_aqi}\n"
            f"Status: Please check the Mahidol AQI report website for details."
        )

        msg = MIMEMultipart()
        msg['From'] = sender_email
        msg['To'] = ", ".join(recipients)
        msg['Subject'] = subject
        msg.attach(MIMEText(body, 'plain'))

        # Send Email
        with smtplib.SMTP(smtp_server, smtp_port) as server:
            server.starttls()
            server.login(sender_email, sender_password)
            server.send_message(msg)
            
        print(f"Successfully sent AQI alert to {len(recipients)} recipients.")

    except FileNotFoundError as e:
        print(f"Configuration or Data file missing: {e}")
        raise e
    except Exception as e:
        print(f"An error occurred while sending alerts: {e}")
        raise e

default_args = {
    'owner': 'airflow',
    'depends_on_past': False,
    'email_on_failure': False,
    'email_on_retry': False,
    'retries': 1,
}

with DAG(
    dag_id='mahidol_aqi_pipeline_v2_alert_1',
    default_args=default_args,
    description='Send AQI-based email alerts using Mahidol AQI data',
    schedule_interval=None,
    start_date=datetime(2025, 3, 20),
    catchup=False,
    tags=['environmental_monitoring', 'mahidol'],
) as dag:

    alert_email_task = PythonOperator(
        task_id='alert_email',
        python_callable=send_aqi_alerts,
    )

    alert_email_task