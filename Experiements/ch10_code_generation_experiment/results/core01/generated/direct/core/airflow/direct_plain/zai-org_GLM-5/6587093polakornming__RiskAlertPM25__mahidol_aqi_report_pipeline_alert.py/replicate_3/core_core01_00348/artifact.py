"""
Mahidol AQI Alert Pipeline

Pipeline ID: 6587093polakornming__RiskAlertPM25__mahidol_aqi_report_pipeline_alert.py
Name: mahidol_aqi_pipeline_v2_alert_1
Purpose: Send AQI-based email alerts using previously prepared Mahidol AQI data
"""

from datetime import datetime, timedelta
import json
import os

from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.utils.email import send_email


# Default arguments for the DAG
default_args = {
    'owner': 'airflow',
    'depends_on_past': False,
    'email_on_failure': True,
    'email_on_retry': False,
    'retries': 1,
    'retry_delay': timedelta(minutes=5),
}

# Location configuration constants
LATITUDE = 13.794606
LONGITUDE = 100.327256
DESCRIPTION = "คณะสิ่งแวดล้อมและทรัพยากรศาสตร์ มหาวิทยาลัยมหิดล"
COUNTRY = "Thailand"
STATE = "Nakhon Pathom"
CITY = "Salaya"

# File paths
DATA_FILE = "/opt/airflow/data/tmp_mahidol.json"
EMAIL_RECIPIENTS_FILE = "/opt/airflow/config/pm25_alert_emails.txt"
CONFIG_FILE = "/opt/airflow/config/config.conf"

# Default AQI threshold for alerts
DEFAULT_AQI_THRESHOLD = 100


def read_config_file(config_path):
    """Read configuration file and return as dictionary."""
    config = {}
    if os.path.exists(config_path):
        with open(config_path, 'r', encoding='utf-8') as f:
            for line in f:
                line = line.strip()
                if line and not line.startswith('#') and '=' in line:
                    key, value = line.split('=', 1)
                    config[key.strip()] = value.strip()
    return config


def read_email_recipients(recipients_file):
    """Read email recipients from file, one email per line."""
    recipients = []
    if os.path.exists(recipients_file):
        with open(recipients_file, 'r', encoding='utf-8') as f:
            for line in f:
                email = line.strip()
                if email and '@' in email:
                    recipients.append(email)
    return recipients


def read_aqi_data(data_file):
    """Read AQI data from JSON file."""
    if os.path.exists(data_file):
        with open(data_file, 'r', encoding='utf-8') as f:
            return json.load(f)
    return None


def get_aqi_level(aqi_value):
    """Determine AQI level and corresponding health message."""
    if aqi_value <= 50:
        return "Good", "Air quality is satisfactory, and air pollution poses little or no risk."
    elif aqi_value <= 100:
        return "Moderate", "Air quality is acceptable. However, there may be a risk for some people who are unusually sensitive to air pollution."
    elif aqi_value <= 150:
        return "Unhealthy for Sensitive Groups", "Members of sensitive groups may experience health effects. The general public is less likely to be affected."
    elif aqi_value <= 200:
        return "Unhealthy", "Some members of the general public may experience health effects; sensitive groups may experience more serious health effects."
    elif aqi_value <= 300:
        return "Very Unhealthy", "Health alert: The risk of health effects is increased for everyone."
    else:
        return "Hazardous", "Health warning of emergency conditions: everyone is more likely to be affected."


def send_aqi_alert_email(**context):
    """
    Send AQI alert email based on prepared Mahidol dataset.

    Reads AQI data, configuration, and email recipients from files,
    then sends alert emails if AQI exceeds threshold.
    """
    # Read configuration
    config = read_config_file(CONFIG_FILE)
    aqi_threshold = int(config.get('AQI_THRESHOLD', DEFAULT_AQI_THRESHOLD))

    # Read email recipients
    recipients = read_email_recipients(EMAIL_RECIPIENTS_FILE)
    if not recipients:
        print("No email recipients found in %s. Skipping alert.", EMAIL_RECIPIENTS_FILE)
        return "no_recipients"

    # Read AQI data
    aqi_data = read_aqi_data(DATA_FILE)
    if not aqi_data:
        print("No AQI data found in %s. Skipping alert.", DATA_FILE)
        return "no_data"

    # Extract AQI and PM2.5 values from data structure
    aqi_value = aqi_data.get('aqi', aqi_data.get('pm25_aqi', 0))
    pm25_value = aqi_data.get('pm25', aqi_data.get('pm25_value', 0))
    timestamp = aqi_data.get('timestamp', aqi_data.get('datetime', datetime.now().isoformat()))

    # Check if alert should be sent based on threshold
    if aqi_value < aqi_threshold:
        print(
            "AQI value %d is below threshold %d. No alert sent.",
            aqi_value,
            aqi_threshold
        )
        return f"aqi_below_threshold_{aqi_value}"

    # Get AQI level and health message
    aqi_level, health_message = get_aqi_level(aqi_value)

    # Prepare email subject and content
    subject = f"AQI Alert: {aqi_level} (AQI: {aqi_value}) - {CITY}, {STATE}, {COUNTRY}"

    html_content = f"""
    <html>
    <head>
        <style>
            body {{ font-family: Arial, sans-serif; line-height: 1.6; }}
            h2 {{ color: #2c3e50; }}
            h3 {{ color: #34495e; border-bottom: 1px solid #ddd; padding-bottom: 5px; }}
            ul {{ margin-left: 20px; }}
            .alert {{ background-color: #fff3cd; padding: 10px; border-radius: 5px; }}
        </style>
    </head>
    <body>
    <h2>Air Quality Index Alert</h2>

    <h3>Location Information</h3>
    <ul>
        <li><strong>Description:</strong> {DESCRIPTION}</li>
        <li><strong>City:</strong> {CITY}</li>
        <li><strong>State:</strong> {STATE}</li>
        <li><strong>Country:</strong> {COUNTRY}</li>
        <li><strong>Coordinates:</strong> {LATITUDE}, {LONGITUDE}</li>
    </ul>

    <h3>Air Quality Data</h3>
    <ul>
        <li><strong>AQI Value:</strong> {aqi_value}</li>
        <li><strong>AQI Level:</strong> {aqi_level}</li>
        <li><strong>PM2.5:</strong> {pm25_value} µg/m³</li>
        <li><strong>Timestamp:</strong> {timestamp}</li>
    </ul>

    <h3>Health Message</h3>
    <div class="alert">
        <p>{health_message}</p>
    </div>

    <hr>
    <p><em>This alert was generated by Mahidol AQI Pipeline on {datetime.now().strftime('%Y-%m-%d %H:%M:%S')}</em></p>
    </body>
    </html>
    """

    # Send email using Airflow's send_email utility
    try:
        send_email(
            to=recipients,
            subject=subject,
            html_content=html_content,
        )
        print("Alert email sent successfully to %d recipient(s).", len(recipients))
        return f"alert_sent_to_{len(recipients)}_recipients"
    except Exception as e:
        print("Failed to send email: %s", str(e))
        raise


# Define the DAG
with DAG(
    dag_id='mahidol_aqi_pipeline_v2_alert_1',
    default_args=default_args,
    description='Send AQI-based email alerts using previously prepared Mahidol AQI data',
    schedule_interval=None,
    start_date=datetime(2025, 3, 20),
    catchup=False,
    tags=['environmental_monitoring', 'aqi', 'alert', 'mahidol', 'pm25'],
) as dag:

    # Alert email task
    alert_email = PythonOperator(
        task_id='alert_email',
        python_callable=send_aqi_alert_email,
    )