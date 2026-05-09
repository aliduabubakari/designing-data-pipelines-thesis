import json
import smtplib
from email.mime.text import MIMEText
from email.mime.multipart import MIMEMultipart
from datetime import datetime, timedelta
from pathlib import Path

from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.utils.dates import days_ago

default_args = {
    'owner': 'airflow',
    'depends_on_past': False,
    'email_on_failure': False,
    'email_on_retry': False,
    'retries': 1,
    'retry_delay': timedelta(minutes=5),
}

def send_aqi_email_alert(**kwargs):
    """
    Send email alerts based on AQI values in the prepared Mahidol dataset.
    """
    # Input file paths
    data_file = Path('/opt/airflow/data/tmp_mahidol.json')
    emails_file = Path('/opt/airflow/config/pm25_alert_emails.txt')
    config_file = Path('/opt/airflow/config/config.conf')
    
    # Parameters from pipeline description
    latitude = kwargs.get('latitude', 13.794606)
    longitude = kwargs.get('longitude', 100.327256)
    description = kwargs.get('description', 'คณะสิ่งแวดล้อมและทรัพยากรศาสตร์ มหาวิทยาลัยมหิดล')
    country = kwargs.get('country', 'Thailand')
    state = kwargs.get('state', 'Nakhon Pathom')
    city = kwargs.get('city', 'Salaya')
    
    # Load AQI data
    if not data_file.exists():
        raise FileNotFoundError(f"AQI data file not found: {data_file}")
    
    with open(data_file, 'r') as f:
        aqi_data = json.load(f)
    
    # Load recipient emails
    if not emails_file.exists():
        raise FileNotFoundError(f"Email list file not found: {emails_file}")
    
    with open(emails_file, 'r') as f:
        recipient_emails = [line.strip() for line in f if line.strip()]
    
    if not recipient_emails:
        raise ValueError("No recipient emails found in the email list file")
    
    # Load configuration
    config = {}
    if config_file.exists():
        with open(config_file, 'r') as f:
            for line in f:
                line = line.strip()
                if line and not line.startswith('#'):
                    if '=' in line:
                        key, value = line.split('=', 1)
                        config[key.strip()] = value.strip()
    
    # Extract email configuration
    smtp_server = config.get('smtp_server', 'smtp.gmail.com')
    smtp_port = int(config.get('smtp_port', 587))
    smtp_username = config.get('smtp_username', '')
    smtp_password = config.get('smtp_password', '')
    
    # Extract alert thresholds
    aqi_threshold = float(config.get('aqi_threshold', 100.0))
    
    # Check if AQI exceeds threshold
    # Assuming the JSON structure contains AQI values
    aqi_value = None
    if isinstance(aqi_data, dict):
        # Try common AQI field names
        for field in ['aqi', 'AQI', 'pm25', 'PM25', 'value', 'Value']:
            if field in aqi_data:
                aqi_value = float(aqi_data[field])
                break
    
    if aqi_value is None:
        # If no specific field found, try to extract first numeric value
        for value in aqi_data.values() if isinstance(aqi_data, dict) else aqi_data:
            if isinstance(value, (int, float)):
                aqi_value = float(value)
                break
    
    if aqi_value is None:
        aqi_value = 0.0
    
    # Prepare email content
    location_info = f"{description}, {city}, {state}, {country}"
    coordinates = f"Latitude: {latitude}, Longitude: {longitude}"
    
    if aqi_value >= aqi_threshold:
        subject = f"⚠️ AQI Alert: High PM2.5 Levels at {location_info}"
        body = f"""
        AQI Alert Notification
        
        Location: {location_info}
        Coordinates: {coordinates}
        
        Current AQI/PM2.5 Value: {aqi_value}
        Alert Threshold: {aqi_threshold}
        
        The AQI/PM2.5 levels have exceeded the safety threshold.
        Please take necessary precautions.
        
        Alert Time: {datetime.now().strftime('%Y-%m-%d %H:%M:%S')}
        """
        alert_status = "ALERT_SENT"
    else:
        subject = f"✅ AQI Status: Normal Levels at {location_info}"
        body = f"""
        AQI Status Notification
        
        Location: {location_info}
        Coordinates: {coordinates}
        
        Current AQI/PM2.5 Value: {aqi_value}
        Alert Threshold: {aqi_threshold}
        
        AQI/PM2.5 levels are within safe limits.
        
        Check Time: {datetime.now().strftime('%Y-%m-%d %H:%M:%S')}
        """
        alert_status = "NO_ALERT_NEEDED"
    
    # Send emails
    emails_sent = 0
    for recipient in recipient_emails:
        try:
            # Create message
            msg = MIMEMultipart()
            msg['From'] = smtp_username
            msg['To'] = recipient
            msg['Subject'] = subject
            
            msg.attach(MIMEText(body, 'plain'))
            
            # Send email
            with smtplib.SMTP(smtp_server, smtp_port) as server:
                server.starttls()
                server.login(smtp_username, smtp_password)
                server.send_message(msg)
            
            emails_sent += 1
            print(f"Email sent successfully to {recipient}")
            
        except Exception as e:
            print(f"Failed to send email to {recipient}: {str(e)}")
            continue
    
    # Log results
    result = {
        'alert_status': alert_status,
        'aqi_value': aqi_value,
        'threshold': aqi_threshold,
        'emails_sent': emails_sent,
        'total_recipients': len(recipient_emails),
        'timestamp': datetime.now().isoformat()
    }
    
    print(f"Alert email task completed: {result}")
    return result

with DAG(
    dag_id='mahidol_aqi_pipeline_v2_alert_1',
    default_args=default_args,
    description='Send AQI-based email alerts using Mahidol AQI data',
    schedule_interval=None,
    start_date=datetime(2025, 3, 20),
    catchup=False,
    tags=['environmental_monitoring', 'alert', 'aqi', 'mahidol'],
) as dag:
    
    alert_email_task = PythonOperator(
        task_id='alert_email',
        python_callable=send_aqi_email_alert,
        op_kwargs={
            'latitude': 13.794606,
            'longitude': 100.327256,
            'description': 'คณะสิ่งแวดล้อมและทรัพยากรศาสตร์ มหาวิทยาลัยมหิดล',
            'country': 'Thailand',
            'state': 'Nakhon Pathom',
            'city': 'Salaya',
        },
        provide_context=True,
    )
    
    alert_email_task