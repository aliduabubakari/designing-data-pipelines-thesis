import json
import os
from datetime import datetime

from airflow.models.dag import DAG
from airflow.operators.python import PythonOperator
from airflow.utils.email import send_email

default_args = {
    "owner": "airflow",
    "depends_on_past": False,
    "start_date": datetime(2025, 3, 20),
    "email_on_failure": False,
    "email_on_retry": False,
    "retries": 0,
}

with DAG(
    dag_id="mahidol_aqi_pipeline_v2_alert_1",
    default_args=default_args,
    schedule_interval=None,
    catchup=False,
    tags=["environmental_monitoring", "aqi", "alert"],
    description="Send AQI-based email alerts using prepared Mahidol AQI data",
) as dag:
    
    def send_aqi_alert_email(**context):
        """Send email alerts based on AQI values in the prepared Mahidol dataset."""
        
        # Parameters for the alert
        params = {
            "LATITUDE": 13.794606,
            "LONGITUDE": 100.327256,
            "DESCRIPTION": "คณะสิ่งแวดล้อมและทรัพยากรศาสตร์ มหาวิทยาลัยมหิดล",
            "COUNTRY": "Thailand",
            "STATE": "Nakhon Pathom",
            "CITY": "Salaya"
        }
        
        # File paths
        data_file = "/opt/airflow/data/tmp_mahidol.json"
        email_list_file = "/opt/airflow/config/pm25_alert_emails.txt"
        config_file = "/opt/airflow/config/config.conf"
        
        # Read AQI data
        try:
            with open(data_file, 'r') as f:
                aqi_data = json.load(f)
        except FileNotFoundError:
            raise FileNotFoundError(f"AQI data file not found: {data_file}")
        except json.JSONDecodeError:
            raise ValueError(f"Invalid JSON in AQI data file: {data_file}")
        
        # Read email list
        try:
            with open(email_list_file, 'r') as f:
                email_list = [line.strip() for line in f if line.strip()]
        except FileNotFoundError:
            raise FileNotFoundError(f"Email list file not found: {email_list_file}")
        
        # Read config (if needed for thresholds)
        alert_threshold = 100  # Default threshold
        try:
            with open(config_file, 'r') as f:
                config_content = f.read()
                # Simple parsing - in real implementation, use configparser
                for line in config_content.split('\n'):
                    if 'ALERT_THRESHOLD' in line:
                        alert_threshold = int(line.split('=')[1].strip())
                        break
        except FileNotFoundError:
            print(f"Config file not found: {config_file}, using default threshold")
        except (ValueError, IndexError):
            print(f"Invalid config format, using default threshold")
        
        # Check if alert is needed
        # Assuming aqi_data contains PM2.5 values
        pm25_value = aqi_data.get('pm25', 0) if isinstance(aqi_data, dict) else 0
        
        if pm25_value > alert_threshold:
            # Prepare email content
            subject = f"🚨 AQI Alert: High PM2.5 Levels Detected - {params['CITY']}, {params['STATE']}"
            
            html_content = f"""
            <html>
            <body>
                <h2>🚨 Air Quality Alert</h2>
                <p><strong>Location:</strong> {params['DESCRIPTION']}</p>
                <p><strong>Address:</strong> {params['CITY']}, {params['STATE']}, {params['COUNTRY']}</p>
                <p><strong>Coordinates:</strong> {params['LATITUDE']}, {params['LONGITUDE']}</p>
                <hr>
                <h3>Current Air Quality Status</h3>
                <p><strong>PM2.5 Level:</strong> {pm25_value} μg/m³</p>
                <p><strong>Alert Threshold:</strong> {alert_threshold} μg/m³</p>
                <p><strong>Status:</strong> <span style="color: red;">⚠️ EXCEEDED SAFE LEVELS</span></p>
                <hr>
                <p><em>This is an automated alert from the Mahidol AQI Monitoring System.</em></p>
                <p><em>Data source: Mahidol AQI report website</em></p>
            </body>
            </html>
            """
            
            # Send email to all recipients
            for email in email_list:
                try:
                    send_email(
                        to=email,
                        subject=subject,
                        html_content=html_content
                    )
                    print(f"Alert sent successfully to {email}")
                except Exception as e:
                    print(f"Failed to send alert to {email}: {str(e)}")
            
            return f"Alerts sent to {len(email_list)} recipients"
        else:
            print(f"PM2.5 level ({pm25_value}) is below threshold ({alert_threshold}). No alert sent.")
            return "No alert needed - PM2.5 levels are safe"
    
    alert_email = PythonOperator(
        task_id="alert_email",
        python_callable=send_aqi_alert_email,
        doc_md="Send email alerts based on AQI values in the prepared Mahidol dataset"
    )