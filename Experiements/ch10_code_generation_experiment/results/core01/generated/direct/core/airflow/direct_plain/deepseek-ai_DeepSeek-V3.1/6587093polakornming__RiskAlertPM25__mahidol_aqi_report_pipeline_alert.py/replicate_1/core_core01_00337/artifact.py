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
    
    # Read email recipients
    with open('/opt/airflow/config/pm25_alert_emails.txt', 'r') as f:
        recipients = [line.strip() for line in f.readlines() if line.strip()]
    
    # Read configuration
    with open('/opt/airflow/config/config.conf', 'r') as f:
        config_content = f.read()
    
    # Extract AQI value (assuming structure based on typical AQI data)
    # This is a placeholder - adjust based on actual JSON structure
    aqi_value = aqi_data.get('aqi', 0) if isinstance(aqi_data, dict) else 0
    
    # Email configuration (placeholders - should be configured properly)
    email_config = {
        'smtp_server': 'smtp.gmail.com',
        'smtp_port': 587,
        'username': 'your_email@gmail.com',  # Should be configured
        'password': 'your_password'          # Should be configured
    }
    
    # Create email message
    msg = MIMEMultipart()
    msg['From'] = email_config['username']
    msg['To'] = ', '.join(recipients)
    msg['Subject'] = f'AQI Alert - Mahidol University ({aqi_value})'
    
    body = f"""
    AQI Alert Notification
    
    Location: {13.794606}, {100.327256}
    Description: คณะสิ่งแวดล้อมและทรัพยากรศาสตร์ มหาวิทยาลัยมหิดล
    Country: Thailand
    State: Nakhon Pathom
    City: Salaya
    
    Current AQI Value: {aqi_value}
    
    Please take appropriate precautions.
    """
    
    msg.attach(MIMEText(body, 'plain'))
    
    # Send email
    try:
        server = smtplib.SMTP(email_config['smtp_server'], email_config['smtp_port'])
        server.starttls()
        server.login(email_config['username'], email_config['password'])
        server.send_message(msg)
        server.quit()
        print("Email alert sent successfully")
    except Exception as e:
        print(f"Failed to send email alert: {str(e)}")
        raise

default_args = {
    'owner': 'airflow',
    'start_date': datetime(2025, 3, 20),
    'retries': 1,
}

with DAG(
    'mahidol_aqi_pipeline_v2_alert_1',
    default_args=default_args,
    description='Send AQI-based email alerts for Mahidol University',
    schedule_interval=None,
    catchup=False,
    tags=['environmental_monitoring'],
) as dag:
    
    alert_email_task = PythonOperator(
        task_id='alert_email',
        python_callable=send_aqi_email_alert,
    )