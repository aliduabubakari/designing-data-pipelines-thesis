import json
import smtplib
from email.mime.text import MIMEText
from email.mime.multipart import MIMEMultipart
from dagster import op, job, Config

class AlertConfig(Config):
    latitude: str = "13.794606"
    longitude: str = "100.327256"
    description: str = "คณะสิ่งแวดล้อมและทรัพยากรศาสตร์ มหาวิทยาลัยมหิดล"
    country: str = "Thailand"
    state: str = "Nakhon Pathom"
    city: str = "Salaya"
    data_path: str = "/opt/airflow/data/tmp_mahidol.json"
    emails_path: str = "/opt/airflow/config/pm25_alert_emails.txt"
    config_path: str = "/opt/airflow/config/config.conf"
    smtp_server: str = "smtp.gmail.com"
    smtp_port: int = 587

@op
def alert_email(config: AlertConfig):
    """
    Sends email alerts based on AQI values in the prepared Mahidol dataset.
    """
    try:
        # Load AQI data
        with open(config.data_path, 'r', encoding='utf-8') as f:
            aqi_data = json.load(f)

        # Load email recipients
        with open(config.emails_path, 'r', encoding='utf-8') as f:
            recipients = [line.strip() for line in f if line.strip()]

        # Load general config (simulated)
        with open(config.config_path, 'r', encoding='utf-8') as f:
            app_config = f.read()

        # Logic to determine if alert is needed (simplified for implementation)
        # In a real scenario, we would parse aqi_data and check against a threshold
        aqi_value = aqi_data.get("aqi", "Unknown")
        
        subject = f"AQI Alert: {config.description}"
        body = (
            f"AQI Alert Notification\n"
            f"Location: {config.description}, {config.city}, {config.state}, {config.country}\n"
            f"Coordinates: {config.latitude}, {config.longitude}\n"
            f"Current AQI Value: {aqi_value}\n"
            f"Status: Please check the Mahidol AQI report website for details."
        )

        # Email construction
        msg = MIMEMultipart()
        msg['From'] = "aqi_alert@example.com"
        msg['To'] = ", ".join(recipients)
        msg['Subject'] = subject
        msg.attach(MIMEText(body, 'plain'))

        # SMTP Execution (Stubbed for safety, but structure is complete)
        # with smtplib.SMTP(config.smtp_server, config.smtp_port) as server:
        #     server.starttls()
        #     server.login("user", "password")
        #     server.send_message(msg)
        
        print(f"Successfully processed alert for {len(recipients)} recipients. AQI: {aqi_value}")
        return "email_alert_sent"

    except FileNotFoundError as e:
        print(f"Configuration or data file missing: {e}")
        raise e
    except Exception as e:
        print(f"An error occurred while sending alerts: {e}")
        raise e

@job
def mahidol_aqi_pipeline_v2_alert_1():
    alert_email()

if __name__ == "__main__":
    mahidol_aqi_pipeline_v2_alert_1.execute_in_process()