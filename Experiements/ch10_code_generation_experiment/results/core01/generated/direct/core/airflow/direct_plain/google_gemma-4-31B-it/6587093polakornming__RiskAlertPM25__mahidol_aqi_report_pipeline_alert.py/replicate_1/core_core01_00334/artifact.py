import json
import smtplib
from email.mime.text import MIMEText
from datetime import datetime
from airflow import DAG
from airflow.operators.python import PythonOperator

# Default arguments for the DAG
default_args = {
    'owner': 'airflow',
    'depends_on_past': False,
    'email_on_failure': False,
    'email_on_retry': False,
    'retries': 1,
}

def send_aqi_alert_email(**kwargs):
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
        # 1. Load AQI Data
        with open(DATA_FILE, 'r', encoding='utf-8') as f:
            aqi_data = json.load(f)
        
        # 2. Load Recipient Emails
        with open(EMAILS_FILE, 'r', encoding='utf-8') as f:
            recipients = [line.strip() for line in f if line.strip()]
        
        # 3. Load Config (Assuming key=value format)
        config = {}
        with open(CONFIG_FILE, 'r', encoding='utf-8') as f:
            for line in f:
                if '=' in line:
                    k, v = line.split('=', 1)
                    config[k.strip()] = v.strip()

        # Extract AQI value (assuming a standard JSON structure from Mahidol API)
        # If the JSON is a list, we take the first entry; otherwise, the object itself.
        current_aqi = aqi_data[0]['aqi'] if isinstance(aqi_data, list) else aqi_data.get('aqi', 'Unknown')
        
        # Construct Email Content
        subject = f"AQI Alert: {params['CITY']}, {params['COUNTRY']}"
        body = (
            f"AQI Alert Notification\n"
            f"-----------------------\n"
            f"Location: {params['DESCRIPTION']}\n"
            f"City: {params['CITY']}, {params['STATE']}\n"
            f"Coordinates: {params['LATITUDE']}, {params['LONGITUDE']}\n"
            f"Current AQI: {current_aqi}\n"
            f"Timestamp: {datetime.now().strftime('%Y-%m-%d %H:%M:%S')}\n"
        )

        # Email Configuration (Using defaults from description)
        smtp_server = "smtp.gmail.com"
        smtp_port = 587
        # In a real scenario, these would be fetched from Airflow Variables or Connections
        sender_email = config.get('SMTP_USER', 'airflow@example.com')
        sender_password = config.get('SMTP_PASS', 'password')

        msg = MIMEText(body)
        msg['Subject'] = subject
        msg['From'] = sender_email
        msg['To'] = ", ".join(recipients)

        with smtplib.SMTP(smtp_server, smtp_port) as server:
            server.starttls()
            server.login(sender_email, sender_password)
            server.sendmail(sender_email, recipients, msg.as_string())
            
        print(f"Successfully sent AQI alert to {len(recipients)} recipients.")

    except Exception as e:
        print(f"Error sending AQI alert: {str(e)}")
        raise e

with DAG(
    dag_id='mahidol_aqi_pipeline_v2_alert_1',
    description='Send AQI-based email alerts using Mahidol AQI data',
    schedule_interval=None,
    start_date=datetime(2025, 3, 20),
    catchup=False,
    default_args=default_args,
    tags=['environmental_monitoring', 'mahidol'],
) as dag:

    alert_email_task = PythonOperator(
        task_id='alert_email',
        python_callable=send_aqi_alert_email,
    )

    alert_email_task