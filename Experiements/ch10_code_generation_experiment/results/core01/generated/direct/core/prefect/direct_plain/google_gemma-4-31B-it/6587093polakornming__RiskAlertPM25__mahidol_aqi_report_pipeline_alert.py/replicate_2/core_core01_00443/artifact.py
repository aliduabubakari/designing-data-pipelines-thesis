import json
import smtplib
from email.mime.text import MIMEText
from email.mime.multipart import MIMEMultipart
from prefect import flow, task

@task
def alert_email(
    data_path="/opt/airflow/data/tmp_mahidol.json",
    emails_path="/opt/airflow/config/pm25_alert_emails.txt",
    config_path="/opt/airflow/config/config.conf",
    latitude=13.794606,
    longitude=100.327256,
    description="คณะสิ่งแวดล้อมและทรัพยากรศาสตร์ มหาวิทยาลัยมหิดล",
    country="Thailand",
    state="Nakhon Pathom",
    city="Salaya"
):
    """
    Sends email alerts based on AQI values in the prepared Mahidol dataset.
    """
    # Load AQI data
    try:
        with open(data_path, 'r', encoding='utf-8') as f:
            aqi_data = json.load(f)
    except FileNotFoundError:
        return f"Error: Data file not found at {data_path}"

    # Load email recipients
    try:
        with open(emails_path, 'r', encoding='utf-8') as f:
            recipients = [line.strip() for line in f if line.strip()]
    except FileNotFoundError:
        return f"Error: Emails config file not found at {emails_path}"

    # Load general config (e.g., SMTP credentials)
    config = {}
    try:
        with open(config_path, 'r', encoding='utf-8') as f:
            for line in f:
                if '=' in line:
                    k, v = line.strip().split('=', 1)
                    config[k] = v
    except FileNotFoundError:
        # Fallback defaults if config file is missing
        config = {
            "SMTP_SERVER": "smtp.gmail.com",
            "SMTP_PORT": "587",
            "SMTP_USER": "default@gmail.com",
            "SMTP_PASS": "app-password"
        }

    # Determine if alert is needed (Logic based on AQI data)
    # Assuming aqi_data is a list or dict containing a 'value' or 'aqi' key
    current_aqi = aqi_data.get('aqi', 0) if isinstance(aqi_data, dict) else 0
    
    # Threshold for alert (Example: 50)
    if current_aqi > 50:
        msg = MIMEMultipart()
        msg['From'] = config.get("SMTP_USER")
        msg['To'] = ", ".join(recipients)
        msg['Subject'] = f"AQI Alert: {city}, {state}"

        body = (
            f"AQI Alert Triggered!\n\n"
            f"Location: {description}\n"
            f"City: {city}, {state}, {country}\n"
            f"Coordinates: {latitude}, {longitude}\n"
            f"Current AQI: {current_aqi}\n"
        )
        msg.attach(MIMEText(body, 'plain'))

        try:
            server = smtplib.SMTP(config.get("SMTP_SERVER"), int(config.get("SMTP_PORT", 587)))
            server.starttls()
            server.login(config.get("SMTP_USER"), config.get("SMTP_PASS"))
            server.sendmail(config.get("SMTP_USER"), recipients, msg.as_string())
            server.quit()
            return "Email alert sent successfully."
        except Exception as e:
            return f"Failed to send email: {str(e)}"
    else:
        return f"AQI value {current_aqi} is below threshold. No alert sent."

@flow(name="mahidol_aqi_pipeline_v2_alert_1")
def mahidol_aqi_report_pipeline_alert():
    """
    Orchestration flow for Mahidol AQI Alert Pipeline.
    Note: This is a batch execution model. 
    For scheduling, create a Prefect Deployment with a Cron schedule.
    """
    # Execute the alerting task
    # Using .submit() for consistency with parallelism constraints, though linear here
    future = alert_email.submit(
        data_path="/opt/airflow/data/tmp_mahidol.json",
        emails_path="/opt/airflow/config/pm25_alert_emails.txt",
        config_path="/opt/airflow/config/config.conf",
        latitude=13.794606,
        longitude=100.327256,
        description="คณะสิ่งแวดล้อมและทรัพยากรศาสตร์ มหาวิทยาลัยมหิดล",
        country="Thailand",
        state="Nakhon Pathom",
        city="Salaya"
    )
    
    result = future.result()
    print(result)

if __name__ == "__main__":
    mahidol_aqi_report_pipeline_alert()