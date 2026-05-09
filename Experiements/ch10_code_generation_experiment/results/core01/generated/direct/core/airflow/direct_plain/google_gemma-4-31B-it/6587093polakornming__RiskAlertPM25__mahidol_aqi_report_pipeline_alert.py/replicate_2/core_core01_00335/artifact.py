from datetime import datetime, timedelta
import json
import smtplib
from email.mime.text import MIMEText
from email.mime.multipart import MIMEMultipart
from airflow import DAG
from airflow.operators.python import PythonOperator

# Default arguments for the DAG
default_args = {
    'owner': 'airflow',
    'depends_on_past': False,
    'start_date': datetime(2025, 3, 20),
    'email_on_failure': False,
    'email_on_retry': False,
    'retries': 1,
    'retry_delay': timedelta(minutes=5),
}

def send_aqi_alert_email(**kwargs):
    """
    Reads AQI data and recipient list to send email alerts.
    """
    # Configuration and Data Paths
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
                    k, v = line.strip().split('=', 1)
                    config[k] = v

        # Extract AQI value (assuming a standard structure from the JSON)
        # If the JSON is a list, we take the latest; if a dict, we look for 'aqi'
        current_aqi = aqi_data.get('aqi') if isinstance(aqi_data, dict) else aqi_data[-1].get('aqi')
        
        if current_aqi is None:
            print("No AQI value found in data file. Skipping alert.")
            return

        # Determine if alert is needed (Threshold logic usually resides in config.conf)
        threshold = int(config.get('AQI_THRESHOLD', 50))
        if current_aqi < threshold:
            print(f"Current AQI {current_aqi} is below threshold {threshold}. No alert sent.")
            return

        # 4. Construct Email
        msg = MIMEMultipart()
        msg['From'] = config.get('SMTP_USER', 'aqi-alert@mahidol.ac.th')
        msg['To'] = ", ".join(recipients)
        msg['Subject'] = f"AQI Alert: High Pollution Detected in {params['CITY']}"

        body = (
            f"Warning: High AQI levels detected.\n\n"
            f"Location: {params['DESCRIPTION']}\n"
            f"City: {params['CITY']}, {params['STATE']}, {params['COUNTRY']}\n"
            f"Coordinates: {params['LATITUDE']}, {params['LONGITUDE']}\n"
            f"Current AQI: {current_aqi}\n"
            f"Threshold: {threshold}\n\n"
            f"Please take necessary precautions."
        )
        msg.attach(MIMEText(body, 'plain'))

        # 5. Send Email via SMTP
        # Using defaults from description: smtp.gmail.com:587
        with smtplib.SMTP('smtp.gmail.com', 587) as server:
            server.starttls()
            server.login(config.get('SMTP_USER'), config.get('SMTP_PASSWORD'))
            server.send_message(msg)
            
        print(f"Alert email successfully sent to {len(recipients)} recipients.")

    except FileNotFoundError as e:
        print(f"Configuration or data file missing: {e}")
        raise
    except Exception as e:
        print(f"An error occurred while sending the alert: {e}")
        raise

with DAG(
    dag_id='mahidol_aqi_pipeline_v2_alert_1',
    default_args=default_args,
    description='Send AQI-based email alerts using Mahidol AQI data',
    schedule_interval=None,  # Manual execution
    catchup=False,
    tags=['environmental_monitoring', 'mahidol'],
) as dag:

    alert_email_task = PythonOperator(
        task_id='alert_email',
        python_callable=send_aqi_alert_email,
    )

    alert_email_task