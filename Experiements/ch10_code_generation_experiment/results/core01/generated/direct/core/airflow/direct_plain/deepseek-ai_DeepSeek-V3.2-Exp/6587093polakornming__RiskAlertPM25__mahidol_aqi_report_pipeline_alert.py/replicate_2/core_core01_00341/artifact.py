import json
import smtplib
from email.mime.text import MIMEText
from email.mime.multipart import MIMEMultipart
from datetime import datetime, timedelta
from pathlib import Path
import configparser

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

def send_aqi_email_alert(**context):
    """
    Send email alerts based on AQI values in the prepared Mahidol dataset.
    """
    # Load configuration files
    config_path = Path('/opt/airflow/config/config.conf')
    emails_path = Path('/opt/airflow/config/pm25_alert_emails.txt')
    data_path = Path('/opt/airflow/data/tmp_mahidol.json')
    
    # Read configuration
    config = configparser.ConfigParser()
    config.read(config_path)
    
    # Read recipient emails
    with open(emails_path, 'r') as f:
        recipient_emails = [line.strip() for line in f if line.strip()]
    
    # Read AQI data
    with open(data_path, 'r') as f:
        aqi_data = json.load(f)
    
    # Get parameters from context
    params = context['params']
    latitude = params.get('LATITUDE', 13.794606)
    longitude = params.get('LONGITUDE', 100.327256)
    description = params.get('DESCRIPTION', 'คณะสิ่งแวดล้อมและทรัพยากรศาสตร์ มหาวิทยาลัยมหิดล')
    country = params.get('COUNTRY', 'Thailand')
    state = params.get('STATE', 'Nakhon Pathom')
    city = params.get('CITY', 'Salaya')
    
    # Extract AQI value (assuming structure based on typical AQI data)
    # This is a simplified example - adjust based on actual JSON structure
    aqi_value = aqi_data.get('aqi', aqi_data.get('pm25', aqi_data.get('value', 0)))
    
    # Determine alert level based on AQI value
    if aqi_value <= 50:
        alert_level = "Good"
        color = "green"
    elif aqi_value <= 100:
        alert_level = "Moderate"
        color = "yellow"
    elif aqi_value <= 150:
        alert_level = "Unhealthy for Sensitive Groups"
        color = "orange"
    elif aqi_value <= 200:
        alert_level = "Unhealthy"
        color = "red"
    elif aqi_value <= 300:
        alert_level = "Very Unhealthy"
        color = "purple"
    else:
        alert_level = "Hazardous"
        color = "maroon"
    
    # Email configuration (using Gmail SMTP as specified)
    smtp_server = 'smtp.gmail.com'
    smtp_port = 587
    
    # These would typically come from Airflow Connections or config file
    # Using placeholders - should be configured in Airflow Connections
    sender_email = config.get('email', 'sender', fallback='your_email@gmail.com')
    sender_password = config.get('email', 'password', fallback='your_app_password')
    
    # Create email content
    subject = f"AQI Alert: {alert_level} at {description}"
    
    html_content = f"""
    <html>
        <body>
            <h2 style="color: {color};">AQI Alert: {alert_level}</h2>
            <p><strong>Location:</strong> {description}</p>
            <p><strong>Coordinates:</strong> {latitude}, {longitude}</p>
            <p><strong>Address:</strong> {city}, {state}, {country}</p>
            <p><strong>Current AQI Value:</strong> <span style="color: {color}; font-weight: bold;">{aqi_value}</span></p>
            <p><strong>Alert Level:</strong> <span style="color: {color}; font-weight: bold;">{alert_level}</span></p>
            <p><strong>Timestamp:</strong> {datetime.now().strftime('%Y-%m-%d %H:%M:%S')}</p>
            <hr>
            <p>This is an automated alert from the Mahidol AQI Monitoring System.</p>
        </body>
    </html>
    """
    
    # Send email to each recipient
    for recipient_email in recipient_emails:
        try:
            # Create message
            msg = MIMEMultipart('alternative')
            msg['Subject'] = subject
            msg['From'] = sender_email
            msg['To'] = recipient_email
            
            # Attach HTML content
            msg.attach(MIMEText(html_content, 'html'))
            
            # Connect to SMTP server and send email
            with smtplib.SMTP(smtp_server, smtp_port) as server:
                server.starttls()
                server.login(sender_email, sender_password)
                server.send_message(msg)
            
            print(f"Successfully sent alert email to {recipient_email}")
            
        except Exception as e:
            print(f"Failed to send email to {recipient_email}: {str(e)}")
            raise
    
    return f"Sent AQI alerts to {len(recipient_emails)} recipients. AQI Value: {aqi_value}, Level: {alert_level}"

with DAG(
    dag_id='mahidol_aqi_pipeline_v2_alert_1',
    default_args=default_args,
    description='Send AQI-based email alerts using Mahidol AQI data',
    schedule_interval=None,  # Manual execution as specified
    start_date=datetime(2025, 3, 20),
    catchup=False,
    tags=['environmental_monitoring', 'aqi', 'alert'],
) as dag:
    
    alert_email_task = PythonOperator(
        task_id='alert_email',
        python_callable=send_aqi_email_alert,
        params={
            'LATITUDE': 13.794606,
            'LONGITUDE': 100.327256,
            'DESCRIPTION': 'คณะสิ่งแวดล้อมและทรัพยากรศาสตร์ มหาวิทยาลัยมหิดล',
            'COUNTRY': 'Thailand',
            'STATE': 'Nakhon Pathom',
            'CITY': 'Salaya'
        },
        provide_context=True,
    )
    
    alert_email_task