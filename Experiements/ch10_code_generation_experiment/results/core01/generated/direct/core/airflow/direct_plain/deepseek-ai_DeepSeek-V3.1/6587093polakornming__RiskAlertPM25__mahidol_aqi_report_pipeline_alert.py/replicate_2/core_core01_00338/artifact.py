from airflow import DAG
from airflow.operators.python import PythonOperator
from datetime import datetime
import json
import smtplib
from email.mime.text import MIMEText
from email.mime.multipart import MIMEMultipart

def send_aqi_email_alert():
    # Read AQI data
    with open('/opt/airflow/data/tmp_mahidol.json', 'r') as f:
        aqi_data = json.load(f)
    
    # Read email list
    with open('/opt/airflow/config/pm25_alert_emails.txt', 'r') as f:
        email_list = [line.strip() for line in f.readlines()]
    
    # Read config
    with open('/opt/airflow/config/config.conf', 'r') as f:
        config = json.load(f)
    
    # Email configuration (assumed to be in config)
    smtp_server = config.get('smtp_server', 'smtp.gmail.com')
    smtp_port = config.get('smtp_port', 587)
    sender_email = config.get('sender_email')
    sender_password = config.get('sender_password')
    
    # Alert thresholds (assumed to be in config)
    alert_threshold = config.get('alert_threshold', 50)
    
    # Check AQI value and send alert if needed
    aqi_value = aqi_data.get('aqi', 0)
    if aqi_value >= alert_threshold:
        # Create email message
        msg = MIMEMultipart()
        msg['From'] = sender_email
        msg['To'] = ', '.join(email_list)
        msg['Subject'] = f"AQI Alert: {aqi_value} at Mahidol University"
        
        body = f"""
        AQI Alert Notification
        
        Location: {config.get('DESCRIPTION', 'คณะสิ่งแวดล้อมและทรัพยากรศาสตร์ มหาวิทยาลัยมหิดล')}
        Coordinates: {config.get('LATITUDE', 13.794606)}, {config.get('LONGITUDE', 100.327256)}
        City: {config.get('CITY', 'Salaya')}
        State: {config.get('STATE', 'Nakhon Pathom')}
        Country: {config.get('COUNTRY', 'Thailand')}
        
        Current AQI: {aqi_value}
        Alert Threshold: {alert_threshold}
        
        This is an automated alert from the Mahidol AQI Monitoring System.
        """
        
        msg.attach(MIMEText(body, 'plain'))
        
        # Send email
        try:
            server = smtplib.SMTP(smtp_server, smtp_port)
            server.starttls()
            server.login(sender_email, sender_password)
            server.sendmail(sender_email, email_list, msg.as_string())
            server.quit()
            print("Email alert sent successfully")
        except Exception as e:
            print(f"Failed to send email alert: {str(e)}")
            raise
    else:
        print(f"AQI value {aqi_value} below threshold {alert_threshold}, no alert sent")

default_args = {
    'owner': 'airflow',
    'start_date': datetime(2025, 3, 20),
    'retries': 1,
}

with DAG(
    'mahidol_aqi_pipeline_v2_alert_1',
    default_args=default_args,
    description='Send AQI-based email alerts using Mahidol AQI data',
    schedule_interval=None,
    catchup=False,
    tags=['environmental_monitoring'],
) as dag:

    alert_email_task = PythonOperator(
        task_id='alert_email',
        python_callable=send_aqi_email_alert,
    )