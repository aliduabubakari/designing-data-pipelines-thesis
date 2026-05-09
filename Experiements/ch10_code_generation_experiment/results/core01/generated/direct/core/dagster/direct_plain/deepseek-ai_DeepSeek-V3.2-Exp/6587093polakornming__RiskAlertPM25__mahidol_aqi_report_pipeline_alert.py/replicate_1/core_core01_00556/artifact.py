import json
import smtplib
from email.mime.text import MIMEText
from email.mime.multipart import MIMEMultipart
from dagster import op, job, Field, String, get_dagster_logger

logger = get_dagster_logger()

@op(
    config_schema={
        "latitude": Field(String, default_value="13.794606"),
        "longitude": Field(String, default_value="100.327256"),
        "description": Field(String, default_value="คณะสิ่งแวดล้อมและทรัพยากรศาสตร์ มหาวิทยาลัยมหิดล"),
        "country": Field(String, default_value="Thailand"),
        "state": Field(String, default_value="Nakhon Pathom"),
        "city": Field(String, default_value="Salaya"),
        "data_file_path": Field(String, default_value="/opt/airflow/data/tmp_mahidol.json"),
        "email_list_path": Field(String, default_value="/opt/airflow/config/pm25_alert_emails.txt"),
        "config_file_path": Field(String, default_value="/opt/airflow/config/config.conf"),
    }
)
def alert_email(context):
    """Send email alerts based on AQI values in the prepared Mahidol dataset."""
    config = context.op_config
    latitude = config["latitude"]
    longitude = config["longitude"]
    description = config["description"]
    country = config["country"]
    state = config["state"]
    city = config["city"]
    data_file_path = config["data_file_path"]
    email_list_path = config["email_list_path"]
    config_file_path = config["config_file_path"]

    # Load AQI data
    try:
        with open(data_file_path, 'r') as f:
            aqi_data = json.load(f)
        logger.info(f"Loaded AQI data from {data_file_path}")
    except Exception as e:
        logger.error(f"Failed to load AQI data: {e}")
        raise

    # Load email list
    try:
        with open(email_list_path, 'r') as f:
            email_list = [line.strip() for line in f if line.strip()]
        logger.info(f"Loaded email list from {email_list_path}")
    except Exception as e:
        logger.error(f"Failed to load email list: {e}")
        raise

    # Load configuration (assumed to contain email credentials and thresholds)
    try:
        with open(config_file_path, 'r') as f:
            config_content = f.read()
        # Simple parsing: assume key=value format
        config_dict = {}
        for line in config_content.split('\n'):
            if '=' in line:
                key, value = line.split('=', 1)
                config_dict[key.strip()] = value.strip()
        logger.info(f"Loaded configuration from {config_file_path}")
    except Exception as e:
        logger.error(f"Failed to load configuration: {e}")
        raise

    # Extract email credentials and alert thresholds from config
    smtp_server = config_dict.get('smtp_server', 'smtp.gmail.com')
    smtp_port = int(config_dict.get('smtp_port', '587'))
    sender_email = config_dict.get('sender_email', '')
    sender_password = config_dict.get('sender_password', '')
    alert_threshold = float(config_dict.get('alert_threshold', '50.0'))

    # Check AQI values against threshold
    alert_triggered = False
    alert_details = []
    for entry in aqi_data.get('data', []):
        aqi_value = entry.get('aqi', 0)
        if aqi_value > alert_threshold:
            alert_triggered = True
            alert_details.append({
                'location': entry.get('location', 'Unknown'),
                'aqi': aqi_value,
                'timestamp': entry.get('timestamp', 'Unknown')
            })

    if not alert_triggered:
        logger.info("AQI values are below threshold. No alert sent.")
        return "No alert sent"

    # Prepare email content
    subject = f"AQI Alert for {description}"
    body = f"""
AQI Alert Report

Location: {description}
Coordinates: {latitude}, {longitude}
City: {city}, State: {state}, Country: {country}

The following locations have exceeded the AQI threshold of {alert_threshold}:

"""
    for detail in alert_details:
        body += f"- {detail['location']}: AQI {detail['aqi']} at {detail['timestamp']}\n"

    body += "\nPlease take necessary precautions."

    # Send emails
    try:
        server = smtplib.SMTP(smtp_server, smtp_port)
        server.starttls()
        server.login(sender_email, sender_password)

        for recipient in email_list:
            msg = MIMEMultipart()
            msg['From'] = sender_email
            msg['To'] = recipient
            msg['Subject'] = subject
            msg.attach(MIMEText(body, 'plain'))
            server.send_message(msg)
            logger.info(f"Alert email sent to {recipient}")

        server.quit()
        logger.info("All alert emails sent successfully.")
        return "Alert emails sent"
    except Exception as e:
        logger.error(f"Failed to send alert emails: {e}")
        raise

@job
def mahidol_aqi_pipeline_v2_alert_1():
    alert_email()

if __name__ == "__main__":
    mahidol_aqi_pipeline_v2_alert_1.execute_in_process()