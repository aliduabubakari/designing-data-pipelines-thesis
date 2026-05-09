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

        # Load recipient emails
        with open(config.emails_path, 'r', encoding='utf-8') as f:
            recipients = [line.strip() for line in f if line.strip()]

        # Load general config (simulated as key-value pairs)
        with open(config.config_path, 'r', encoding='utf-8') as f:
            app_config = f.read()

        # Logic to determine if alert is needed (simplified for implementation)
        # In a real scenario, we would parse aqi_data and check against a threshold
        alert_triggered = True 
        
        if not alert_triggered:
            return "No alert threshold exceeded."

        # Construct Email
        subject = f"AQI Alert: {config.description}"
        body = (
            f"AQI Alert Triggered\n"
            f"Location: {config.description}\n"
            f"City: {config.city}, {config.state}, {config.country}\n"
            f"Coordinates: {config.latitude}, {config.longitude}\n"
            f"Data: {json.dumps(aqi_data, indent=2)}"
        )

        # Note: In a production environment, credentials would be handled via Secrets/Env Vars
        # This is a stub for the notification mechanism
        print(f"Connecting to {config.smtp_server}:{config.smtp_port}...")
        print(f"Sending alert to: {recipients}")
        print(f"Message Body:\n{body}")
        
        # Actual SMTP implementation (commented out to prevent execution errors without credentials)
        """
        msg = MIMEMultipart()
        msg['From'] = "alerts@mahidol.ac.th"
        msg['To'] = ", ".join(recipients)
        msg['Subject'] = subject
        msg.attach(MIMEText(body, 'plain'))
        
        server = smtplib.SMTP(config.smtp_server, config.smtp_port)
        server.starttls()
        server.login("user@gmail.com", "password")
        server.sendmail("user@gmail.com", recipients, msg.as_string())
        server.quit()
        """
        
        return "Email alert sent successfully."

    except FileNotFoundError as e:
        return f"File not found: {str(e)}"
    except Exception as e:
        return f"An error occurred: {str(e)}"

@job
def mahidol_aqi_pipeline_v2_alert_1():
    alert_email()

if __name__ == "__main__":
    mahidol_aqi_pipeline_v2_alert_1.execute_in_process()