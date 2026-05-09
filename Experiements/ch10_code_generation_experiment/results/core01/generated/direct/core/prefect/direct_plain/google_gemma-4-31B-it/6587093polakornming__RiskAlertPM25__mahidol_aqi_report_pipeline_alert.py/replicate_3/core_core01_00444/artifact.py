import json
import smtplib
from email.mime.text import MIMEText
from email.mime.multipart import MIMEMultipart
from prefect import flow, task

@task
def alert_email(
    data_path: str = "/opt/airflow/data/tmp_mahidol.json",
    emails_path: str = "/opt/airflow/config/pm25_alert_emails.txt",
    config_path: str = "/opt/airflow/config/config.conf",
    latitude: float = 13.794606,
    longitude: float = 100.327256,
    description: str = "คณะสิ่งแวดล้อมและทรัพยากรศาสตร์ มหาวิทยาลัยมหิดล",
    country: str = "Thailand",
    state: str = "Nakhon Pathom",
    city: str = "Salaya"
):
    """
    Sends email alerts based on AQI values in the prepared Mahidol dataset.
    """
    # Load AQI data
    try:
        with open(data_path, 'r', encoding='utf-8') as f:
            aqi_data = json.load(f)
    except FileNotFoundError:
        print(f"Data file not found at {data_path}")
        return "Error: Data file missing"

    # Load recipient emails
    try:
        with open(emails_path, 'r', encoding='utf-8') as f:
            recipients = [line.strip() for line in f if line.strip()]
    except FileNotFoundError:
        print(f"Emails config not found at {emails_path}")
        return "Error: Recipients file missing"

    # Load general config (e.g., SMTP credentials)
    config = {}
    try:
        with open(config_path, 'r', encoding='utf-8') as f:
            for line in f:
                if '=' in line:
                    k, v = line.strip().split('=', 1)
                    config[k] = v
    except FileNotFoundError:
        print(f"Config file not found at {config_path}")
        # Fallback defaults for demonstration
        config = {"SMTP_USER": "default@gmail.com", "SMTP_PASS": "password"}

    # Determine if alert is needed (Logic based on AQI data)
    # Assuming aqi_data is a list or dict containing a 'value' or 'aqi' key
    current_aqi = aqi_data.get('aqi', 0) if isinstance(aqi_data, dict) else 0
    
    # Threshold for alert (Example: 50)
    if current_aqi < 50:
        print(f"AQI {current_aqi} is within safe limits. No alert sent.")
        return "No alert needed"

    # Construct Email
    msg = MIMEMultipart()
    msg['From'] = config.get("SMTP_USER", "aqi-alert@mahidol.ac.th")
    msg['To'] = ", ".join(recipients)
    msg['Subject'] = f"AQI Alert: {city}, {state}"

    body = (
        f"AQI Alert Triggered!\n\n"
        f"Location: {description}\n"
        f"City: {city}, {state}, {country}\n"
        f"Coordinates: {latitude}, {longitude}\n"
        f"Current AQI: {current_aqi}\n"
        f"Please take necessary precautions."
    )
    msg.attach(MIMEText(body, 'plain'))

    # Send Email via SMTP
    try:
        server = smtplib.SMTP('smtp.gmail.com', 587)
        server.starttls()
        server.login(config.get("SMTP_USER"), config.get("SMTP_PASS"))
        server.sendmail(msg['From'], recipients, msg.as_string())
        server.quit()
        return "email_alert_sent"
    except Exception as e:
        print(f"Failed to send email: {e}")
        return f"Error: {str(e)}"

@flow(name="mahidol_aqi_pipeline_v2_alert_1")
def mahidol_aqi_report_pipeline_alert():
    """
    Orchestration flow for Mahidol AQI Alerting.
    Note: This is a batch execution model. 
    For scheduling, create a Prefect Deployment with a Cron schedule.
    """
    # The pipeline is linear and consists of a single active task
    result = alert_email()
    return result

if __name__ == "__main__":
    # Local execution
    mahidol_aqi_report_pipeline_alert()