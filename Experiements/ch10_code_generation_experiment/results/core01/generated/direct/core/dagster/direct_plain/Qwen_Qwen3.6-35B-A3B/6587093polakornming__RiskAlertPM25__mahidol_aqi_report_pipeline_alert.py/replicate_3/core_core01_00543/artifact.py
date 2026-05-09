import json
import smtplib
from email.mime.text import MIMEText
from email.mime.multipart import MIMEMultipart
from typing import Dict, Any, List

from dagster import op, job, ConfigurableResource, Out


class SmtpResource(ConfigurableResource):
    host: str = "smtp.gmail.com"
    port: int = 587
    user: str = "your_email@gmail.com"
    password: str = "your_app_password"


@op(
    name="send_aqi_alert",
    config_schema={
        "aqi_data_path": str,
        "email_list_path": str,
        "config_path": str,
        "latitude": float,
        "longitude": float,
        "description": str,
        "country": str,
        "state": str,
        "city": str,
        "alert_threshold": float,
    },
    out=Out()
)
def send_aqi_alert(context, smtp: SmtpResource):
    cfg = context.op_config

    # Read inputs
    with open(cfg["aqi_data_path"], "r", encoding="utf-8") as f:
        aqi_data = json.load(f)

    with open(cfg["email_list_path"], "r", encoding="utf-8") as f:
        recipients = [line.strip() for line in f if line.strip()]

    with open(cfg["config_path"], "r", encoding="utf-8") as f:
        _ = f.read()  # Load configuration as required by pipeline

    # Evaluate AQI data
    max_aqi = 0.0
    alert_triggered = False
    for record in aqi_data:
        aqi_val = record.get("aqi") or record.get("pm25") or 0
        try:
            aqi_val = float(aqi_val)
        except (ValueError, TypeError):
            continue
        if aqi_val > max_aqi:
            max_aqi = aqi_val
        if aqi_val > cfg["alert_threshold"]:
            alert_triggered = True

    if not alert_triggered:
        context.log.info("AQI values are within normal range. No alert sent.")
        return {"status": "no_alert", "max_aqi": max_aqi}

    # Compose email
    subject = f"AQI Alert: {cfg['city']}, {cfg['country']}"
    body = (
        f"Location: {cfg['description']} ({cfg['city']}, {cfg['state']}, {cfg['country']})\n"
        f"Coordinates: {cfg['latitude']}, {cfg['longitude']}\n"
        f"Current Max AQI: {max_aqi}\n"
        f"Threshold: {cfg['alert_threshold']}\n"
        f"Please review the Mahidol AQI report."
    )

    msg = MIMEMultipart()
    msg["From"] = smtp.user
    msg["To"] = ", ".join(recipients)
    msg["Subject"] = subject
    msg.attach(MIMEText(body, "plain"))

    # Send email
    try:
        with smtplib.SMTP(smtp.host, smtp.port) as server:
            server.starttls()
            server.login(smtp.user, smtp.password)
            server.sendmail(smtp.user, recipients, msg.as_string())
        context.log.info(f"Alert email sent successfully to {recipients}")
        return {"status": "alert_sent", "max_aqi": max_aqi, "recipients": recipients}
    except Exception as e:
        context.log.error(f"Failed to send alert email: {e}")
        raise RuntimeError(f"Email sending failed: {e}")


@job(
    name="mahidol_aqi_pipeline_v2_alert_1",
    resource_defs={"smtp": SmtpResource}
)
def mahidol_aqi_pipeline_v2_alert_1():
    send_aqi_alert()


if __name__ == "__main__":
    mahidol_aqi_pipeline_v2_alert_1.execute_in_process(
        run_config={
            "ops": {
                "send_aqi_alert": {
                    "config": {
                        "aqi_data_path": "/opt/airflow/data/tmp_mahidol.json",
                        "email_list_path": "/opt/airflow/config/pm25_alert_emails.txt",
                        "config_path": "/opt/airflow/config/config.conf",
                        "latitude": 13.794606,
                        "longitude": 100.327256,
                        "description": "คณะสิ่่งแวดล้อมและทรัพยากรศาสตร์ มหาวิทยาลัยมหิดล",
                        "country": "Thailand",
                        "state": "Nakhon Pathom",
                        "city": "Salaya",
                        "alert_threshold": 50.0,
                    }
                }
            },
            "resources": {
                "smtp": {
                    "config": {
                        "host": "smtp.gmail.com",
                        "port": 587,
                        "user": "your_email@gmail.com",
                        "password": "your_app_password",
                    }
                }
            }
        }
    )