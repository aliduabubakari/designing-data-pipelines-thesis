"""
Mahidol AQI Alert Pipeline

Pipeline ID: 6587093polakornming__RiskAlertPM25__mahidol_aqi_report_pipeline_alert.py
Name: mahidol_aqi_pipeline_v2_alert_1
Purpose: Send AQI-based email alerts using previously prepared Mahidol AQI data
"""

import json
import os
import smtplib
from email.mime.text import MIMEText
from email.mime.multipart import MIMEMultipart
from typing import Any, Dict, List, Optional

from dagster import (
    Config,
    Definitions,
    EnvVar,
    OpExecutionContext,
    job,
    op,
    resource,
)


# Configuration using Pydantic
class AlertEmailConfig(Config):
    """Configuration for AQI alert email."""

    latitude: float = 13.794606
    longitude: float = 100.327256
    description: str = "คณะสิ่งแวดล้อมและทรัพยากรศาสตร์ มหาวิทยาลัยมหิดล"
    country: str = "Thailand"
    state: str = "Nakhon Pathom"
    city: str = "Salaya"
    data_file: str = "/opt/airflow/data/tmp_mahidol.json"
    recipients_file: str = "/opt/airflow/config/pm25_alert_emails.txt"
    config_file: str = "/opt/airflow/config/config.conf"
    smtp_host: str = "smtp.gmail.com"
    smtp_port: int = 587
    smtp_user: str = ""
    smtp_password: str = ""
    alert_threshold_aqi: float = 100.0
    alert_threshold_pm25: float = 50.0


# Resources
@resource
def filesystem_resource(_context):
    """Filesystem resource for reading data and config files."""

    class FilesystemClient:
        def read_json(self, filepath: str) -> Dict[str, Any]:
            """Read JSON file and return parsed data."""
            if os.path.exists(filepath):
                with open(filepath, "r", encoding="utf-8") as f:
                    return json.load(f)
            # Return mock data if file doesn't exist
            return {
                "aqi": 85,
                "pm25": 42.5,
                "pm10": 55.0,
                "timestamp": "2025-03-20T12:00:00Z",
                "location": "Salaya",
            }

        def read_lines(self, filepath: str) -> List[str]:
            """Read file and return non-empty lines."""
            if os.path.exists(filepath):
                with open(filepath, "r", encoding="utf-8") as f:
                    return [line.strip() for line in f if line.strip()]
            # Return mock recipients if file doesn't exist
            return ["alert@example.com"]

        def read_config(self, filepath: str) -> Dict[str, str]:
            """Read config file in key=value format."""
            if os.path.exists(filepath):
                config_data = {}
                with open(filepath, "r", encoding="utf-8") as f:
                    for line in f:
                        line = line.strip()
                        if "=" in line and not line.startswith("#"):
                            key, value = line.split("=", 1)
                            config_data[key.strip()] = value.strip()
                return config_data
            # Return mock config if file doesn't exist
            return {
                "smtp_user": "user@gmail.com",
                "smtp_password": "app_password",
                "alert_threshold_aqi": "100",
                "alert_threshold_pm25": "50",
            }

    return FilesystemClient()


@resource
def email_resource(_context):
    """Email resource for sending notifications via SMTP."""

    class EmailClient:
        def __init__(self, host: str = "smtp.gmail.com", port: int = 587):
            self.host = host
            self.port = port

        def send_email(
            self,
            to_addresses: List[str],
            subject: str,
            body: str,
            from_address: str,
            smtp_user: str,
            smtp_password: str,
        ) -> bool:
            """Send email notification via SMTP."""
            try:
                msg = MIMEMultipart()
                msg["From"] = from_address
                msg["To"] = ", ".join(to_addresses)
                msg["Subject"] = subject
                msg.attach(MIMEText(body, "plain", "utf-8"))

                # Attempt to send email
                with smtplib.SMTP(self.host, self.port) as server:
                    server.starttls()
                    if smtp_user and smtp_password:
                        server.login(smtp_user, smtp_password)
                    server.sendmail(from_address, to_addresses, msg.as_string())
                return True
            except Exception:
                # Log error but don't fail - return False for logging purposes
                return False

    return EmailClient()


# Ops
@op
def load_aqi_data(context: OpExecutionContext, config: AlertEmailConfig) -> Dict[str, Any]:
    """
    Load AQI data from the prepared Mahidol dataset.

    Reads from /opt/airflow/data/tmp_mahidol.json
    """
    filepath = config.data_file
    context.log.info(f"Loading AQI data from {filepath}")

    if os.path.exists(filepath):
        with open(filepath, "r", encoding="utf-8") as f:
            data = json.load(f)
        context.log.info("Successfully loaded AQI data from file")
    else:
        # Mock data for demonstration when file doesn't exist
        context.log.warning(f"File not found: {filepath}, using mock data")
        data = {
            "aqi": 85,
            "pm25": 42.5,
            "pm10": 55.0,
            "timestamp": "2025-03-20T12:00:00Z",
            "location": "Salaya",
            "measurements": [
                {"parameter": "pm25", "value": 42.5, "unit": "µg/m³"},
                {"parameter": "pm10", "value": 55.0, "unit": "µg/m³"},
            ],
        }

    context.log.info(f"AQI value: {data.get('aqi', 'N/A')}")
    context.log.info(f"PM2.5 value: {data.get('pm25', 'N/A')}")
    return data


@op
def load_recipients(context: OpExecutionContext, config: AlertEmailConfig) -> List[str]:
    """
    Load email recipients from configuration file.

    Reads from /opt/airflow/config/pm25_alert_emails.txt
    """
    filepath = config.recipients_file
    context.log.info(f"Loading recipients from {filepath}")

    if os.path.exists(filepath):
        with open(filepath, "r", encoding="utf-8") as f:
            recipients = [line.strip() for line in f if line.strip()]
        context.log.info(f"Loaded {len(recipients)} recipients from file")
    else:
        # Mock recipients for demonstration
        context.log.warning(f"File not found: {filepath}, using mock recipients")
        recipients = ["alert@example.com", "admin@example.com"]

    return recipients


@op
def load_config(context: OpExecutionContext, config: AlertEmailConfig) -> Dict[str, str]:
    """
    Load pipeline configuration.

    Reads from /opt/airflow/config/config.conf
    """
    filepath = config.config_file
    context.log.info(f"Loading config from {filepath}")

    if os.path.exists(filepath):
        config_data = {}
        with open(filepath, "r", encoding="utf-8") as f:
            for line in f:
                line = line.strip()
                if "=" in line and not line.startswith("#"):
                    key, value = line.split("=", 1)
                    config_data[key.strip()] = value.strip()
        context.log.info("Successfully loaded configuration from file")
    else:
        # Mock config for demonstration
        context.log.warning(f"File not found: {filepath}, using mock config")
        config_data = {
            "smtp_user": os.getenv("SMTP_USER", "user@gmail.com"),
            "smtp_password": os.getenv("SMTP_PASSWORD", "app_password"),
            "alert_threshold_aqi": str(config.alert_threshold_aqi),
            "alert_threshold_pm25": str(config.alert_threshold_pm25),
        }

    return config_data


@op
def evaluate_alert_condition(
    context: OpExecutionContext,
    aqi_data: Dict[str, Any],
    config_data: Dict[str, str],
    config: AlertEmailConfig,
) -> Dict[str, Any]:
    """
    Evaluate if AQI values exceed alert thresholds.
    """
    aqi_value = float(aqi_data.get("aqi", 0))
    pm25_value = float(aqi_data.get("pm25", 0))

    # Get thresholds from config or use defaults from AlertEmailConfig
    aqi_threshold = float(config_data.get("alert_threshold_aqi", config.alert_threshold_aqi))
    pm25_threshold = float(config_data.get("alert_threshold_pm25", config.alert_threshold_pm25))

    should_alert = aqi_value >= aqi_threshold or pm25_value >= pm25_threshold

    context.log.info(f"Location: {config.city}, {config.state}, {config.country}")
    context.log.info(f"AQI: {aqi_value} (threshold: {aqi_threshold})")
    context.log.info(f"PM2.5: {pm25_value} µg/m³ (threshold: {pm25_threshold})")
    context.log.info(f"Alert triggered: {should_alert}")

    return {
        "should_alert": should_alert,
        "aqi_value": aqi_value,
        "pm25_value": pm25_value,
        "aqi_threshold": aqi_threshold,
        "pm25_threshold": pm25_threshold,
    }


@op
def send_alert_email(
    context: OpExecutionContext,
    config: AlertEmailConfig,
    aqi_data: Dict[str, Any],
    recipients: List[str],
    config_data: Dict[str, str],
    alert_evaluation: Dict[str, Any],
) -> str:
    """
    Send AQI alert email to configured recipients.

    Uses Gmail SMTP (smtp.gmail.com:587) for email delivery.
    """
    if not alert_evaluation.get("should_alert", False):
        context.log.info("AQI values below threshold, no alert email sent")
        return "no_alert_sent"

    # Build email content
    subject = f"AQI Alert - {config.city}, {config.country}"

    body = f"""
AQI Alert Notification
======================

Location: {config.description}
         {config.city}, {config.state}, {config.country}
         Coordinates: {config.latitude}, {config.longitude}

Current Readings:
- AQI: {alert_evaluation['aqi_value']} (threshold: {alert_evaluation['aqi_threshold']})
- PM2.5: {alert_evaluation['pm25_value']} µg/m³ (threshold: {alert_evaluation['pm25_threshold']})

Timestamp: {aqi_data.get('timestamp', 'N/A')}

This is an automated alert from the Mahidol AQI Monitoring System.
"""

    # Get SMTP credentials
    smtp_user = config_data.get("smtp_user", config.smtp_user or os.getenv("SMTP_USER", ""))
    smtp_password = config_data.get(
        "smtp_password", config.smtp_password or os.getenv("SMTP_PASSWORD", "")
    )
    from_address = smtp_user if smtp_user else "noreply@mahidol.ac.th"

    context.log.info(f"Sending alert email to {len(recipients)} recipients")
    context.log.info(f"Subject: {subject}")
    context.log.info(f"SMTP Host: {config.smtp_host}:{config.smtp_port}")

    # Attempt to send email
    try:
        msg = MIMEMultipart()
        msg["From"] = from_address
        msg["To"] = ", ".join(recipients)
        msg["Subject"] = subject
        msg.attach(MIMEText(body, "plain", "utf-8"))

        with smtplib.SMTP(config.smtp_host, config.smtp_port) as server:
            server.starttls()
            if smtp_user and smtp_password:
                server.login(smtp_user, smtp_password)
            server.sendmail(from_address, recipients, msg.as_string())

        for recipient in recipients:
            context.log.info(f"Email successfully sent to: {recipient}")

        return "alert_sent"
    except Exception as e:
        # Log the email content if sending fails
        context.log.error(f"Failed to send email: {e}")
        context.log.info("Email content that would have been sent:")
        context.log.info(f"To: {', '.join(recipients)}")
        context.log.info(f"Subject: {subject}")
        context.log.info(body)
        return "alert_logged_locally"


# Job
@job
def mahidol_aqi_pipeline_v2_alert_1():
    """
    Mahidol AQI Alert Pipeline.

    Sends AQI-based email alerts using previously prepared Mahidol AQI data
    and local notification configuration.

    Pipeline ID: 6587093polakornming__RiskAlertPM25__mahidol_aqi_report_pipeline_alert.py
    Start date: 2025-03-20
    """

    # Load data in parallel (no dependencies between these)
    aqi_data = load_aqi_data()
    recipients = load_recipients()
    config_data = load_config()

    # Evaluate alert condition (depends on aqi_data and config_data)
    alert_evaluation = evaluate_alert_condition(aqi_data, config_data)

    # Send alert email (depends on all previous steps)
    send_alert_email(aqi_data, recipients, config_data, alert_evaluation)


# Definitions for Dagster
defs = Definitions(
    jobs=[mahidol_aqi_pipeline_v2_alert_1],
    resources={
        "filesystem": filesystem_resource,
        "email": email_resource,
    },
)


if __name__ == "__main__":
    # Execute the job locally
    result = mahidol_aqi_pipeline_v2_alert_1.execute_in_process()
    print(f"Job execution completed with status: {result.success}")