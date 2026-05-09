import json
import smtplib
from email.mime.text import MIMEText
from dagster import op, job

@op(
    name="alert_email",
    config_schema={
        "smtp_server": str,
        "smtp_port": int,
        "sender_email": str,
        "sender_password": str,
        "aqi_threshold": float,
    }
)
def alert_email(context, latitude, longitude, description, country, state, city):
    aqi_data_path = "/opt/airflow/data/tmp_mahidol.json"
    email_list_path = "/opt/airflow/config/pm25_alert_emails.txt"
    config_path = "/opt/airflow/config/config.conf"

    # Read prepared AQI dataset
    with open(aqi_data_path, "r") as f:
        aqi_data = json.load(f)

    # Read recipient list
    with open(email_list_path, "r") as f:
        recipients = [line.strip() for line in f if line.strip()]

    # Read local config file (key=value format)
    local_config = {}
    with open(config_path, "r") as f:
        for line in f:
            line = line.strip()
            if line and not line.startswith("#") and "=" in line:
                k, v = line.split("=", 1)
                local_config[k.strip()] = v.strip()

    # Extract alert parameters from op config
    threshold = context.op_config.get("aqi_threshold", 150.0)
    smtp_server = context.op_config.get("smtp_server", "smtp.gmail.com")
    smtp_port = context.op_config.get("smtp_port", 587)
    sender = context.op_config.get("sender_email", "alert@example.com")
    password = context.op_config.get("sender_password", "password")

    # Determine maximum AQI from the dataset
    aqi_values = [record.get("aqi", record.get("pm25", 0)) for record in aqi_data]
    max_aqi = max(aqi_values) if aqi_values else 0

    if max_aqi >= threshold:
        subject = f"AQI Alert: {max_aqi} in {city}, {state}"
        body = (
            f"Location: {description}\n"
            f"Coordinates: {latitude}, {longitude}\n"
            f"Country: {country}\n"
            f"State: {state}\n"
            f"City: {city}\n"
            f"Max AQI: {max_aqi}\n"
            f"Threshold: {threshold}"
        )

        msg = MIMEText(body)
        msg["Subject"] = subject
        msg["From"] = sender
        msg["To"] = ", ".join(recipients)

        try:
            with smtplib.SMTP(smtp_server, smtp_port) as server:
                server.starttls()
                server.login(sender, password)
                server.sendmail(sender, recipients, msg.as_string())
            context.log.info("Alert email sent successfully.")
        except Exception as e:
            context.log.error(f"Failed to send email: {e}")
    else:
        context.log.info(f"AQI value {max_aqi} is below threshold {threshold}. No alert sent.")

@job(
    name="mahidol_aqi_pipeline_v2_alert_1",
    config={
        "ops": {
            "alert_email": {
                "smtp_server": "smtp.gmail.com",
                "smtp_port": 587,
                "sender_email": "your_email@gmail.com",
                "sender_password": "your_app_password",
                "aqi_threshold": 150.0,
            }
        }
    }
)
def mahidol_aqi_pipeline_v2_alert_1():
    alert_email(
        latitude="13.794606",
        longitude="100.327256",
        description="คณะสิ่ງแวดล้อมและทรัพยากรศาสตร์ มหาวิทยาลัยมหิดล",
        country="Thailand",
        state="Nakhon Pathom",
        city="Salaya"
    )

if __name__ == "__main__":
    mahidol_aqi_pipeline_v2_alert_1.execute_in_process()