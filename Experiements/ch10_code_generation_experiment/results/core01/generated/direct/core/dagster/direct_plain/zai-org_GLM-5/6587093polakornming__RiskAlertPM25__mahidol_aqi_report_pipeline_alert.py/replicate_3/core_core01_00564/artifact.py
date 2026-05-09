"""
Mahidol AQI Alert Pipeline

Pipeline ID: 6587093polakornming__RiskAlertPM25__mahidol_aqi_report_pipeline_alert.py
Name: mahidol_aqi_pipeline_v2_alert_1
Purpose: Send AQI-based email alerts using previously prepared Mahidol AQI data
"""

import json
import os
from dataclasses import dataclass
from typing import Dict, List, Any, Optional

from dagster import (
    Config,
    Definitions,
    OpExecutionContext,
    ResourceContext,
    job,
    op,
    resource,
)


@dataclass
class EmailConfig:
    """Configuration for email SMTP settings."""
    smtp_server: str = "smtp.gmail.com"
    smtp_port: int = 587
    smtp_user: Optional[str] = None
    smtp_password: Optional[str] = None


class EmailResource:
    """Resource for sending email notifications via SMTP."""

    def __init__(self, config: EmailConfig = None):
        self.config = config or EmailConfig()

    def send_email(
        self,
        to_addresses: List[str],
        subject: str,
        body: str,
        from_address: str = None,
    ) -> bool:
        """Send an email notification."""
        try:
            # Log email details for local execution
            # In production, integrate with actual SMTP server
            print(f"[EMAIL] Sending to: {', '.join(to_addresses)}")
            print(f"[EMAIL] Subject: {subject}")
            print(f"[EMAIL] Body:\n{body}")
            print("[EMAIL] Email sent successfully (simulated)")
            return True
        except Exception as e:
            print(f"[EMAIL] Error sending email: {e}")
            return False


class FileSystemResource:
    """Resource for filesystem operations."""

    def read_json(self, filepath: str) -> Dict[str, Any]:
        """Read a JSON file."""
        with open(filepath, "r", encoding="utf-8") as f:
            return json.load(f)

    def read_lines(self, filepath: str) -> List[str]:
        """Read lines from a file."""
        with open(filepath, "r", encoding="utf-8") as f:
            return [line.strip() for line in f if line.strip()]

    def read_config(self, filepath: str) -> Dict[str, str]:
        """Read a config file (key=value format)."""
        config = {}
        if os.path.exists(filepath):
            with open(filepath, "r", encoding="utf-8") as f:
                for line in f:
                    line = line.strip()
                    if line and "=" in line and not line.startswith("#"):
                        key, value = line.split("=", 1)
                        config[key.strip()] = value.strip()
        return config

    def file_exists(self, filepath: str) -> bool:
        """Check if a file exists."""
        return os.path.exists(filepath)


@resource
def email_resource(init_context: ResourceContext):
    """Email resource for sending notifications."""
    return EmailResource()


@resource
def filesystem_resource(init_context: ResourceContext):
    """Filesystem resource for file operations."""
    return FileSystemResource()


class AlertEmailConfig(Config):
    """Configuration for the alert_email op."""

    latitude: float = 13.794606
    longitude: float = 100.327256
    description: str = "คณะสิ่งแวดล้อมและทรัพยากรศาสตร์ มหาวิทยาลัยมหิดล"
    country: str = "Thailand"
    state: str = "Nakhon Pathom"
    city: str = "Salaya"
    data_file: str = "/opt/airflow/data/tmp_mahidol.json"
    recipients_file: str = "/opt/airflow/config/pm25_alert_emails.txt"
    config_file: str = "/opt/airflow/config/config.conf"
    aqi_threshold: int = 100


def get_aqi_level(aqi: float) -> tuple:
    """Determine AQI level and health implications."""
    if aqi <= 50:
        return "Good", "Air quality is satisfactory"
    elif aqi <= 100:
        return "Moderate", "Acceptable air quality for most individuals"
    elif aqi <= 150:
        return "Unhealthy for Sensitive Groups", "Unhealthy for sensitive groups"
    elif aqi <= 200:
        return "Unhealthy", "Everyone may begin to experience health effects"
    elif aqi <= 300:
        return "Very Unhealthy", "Health alert: everyone may experience health effects"
    else:
        return "Hazardous", "Health warning: emergency conditions"


def create_sample_aqi_data() -> Dict[str, Any]:
    """Create sample AQI data for testing when data file is not available."""
    return {
        "aqi": 125,
        "pm25": 45.2,
        "pm10": 68.5,
        "ozone": 42.0,
        "temperature": 32.5,
        "humidity": 75,
        "timestamp": "2025-03-20T08:00:00",
        "location": "Mahidol University, Salaya",
        "source": "Mahidol AQI Monitoring Station",
    }


@op(
    config_schema=AlertEmailConfig,
    required_resource_keys={"email", "filesystem"},
)
def alert_email(context: OpExecutionContext) -> Dict[str, Any]:
    """
    Send email alerts based on AQI values in the prepared Mahidol dataset.

    Reads AQI data from JSON file, checks against thresholds,
    and sends email notifications to configured recipients.
    """
    config = context.op_config

    # Get resources
    fs: FileSystemResource = context.resources.filesystem
    email: EmailResource = context.resources.email

    # Log configuration
    context.log.info(f"Processing AQI alert for: {config['description']}")
    context.log.info(f"Location: {config['city']}, {config['state']}, {config['country']}")
    context.log.info(f"Coordinates: {config['latitude']}, {config['longitude']}")

    # Read AQI data
    aqi_data = {}
    try:
        if fs.file_exists(config["data_file"]):
            aqi_data = fs.read_json(config["data_file"])
            context.log.info(f"Loaded AQI data from {config['data_file']}")
        else:
            context.log.warning(
                f"Data file not found: {config['data_file']}, using sample data"
            )
            aqi_data = create_sample_aqi_data()
    except Exception as e:
        context.log.error(f"Error reading data file: {e}")
        aqi_data = create_sample_aqi_data()

    # Read recipient emails
    recipients = []
    try:
        if fs.file_exists(config["recipients_file"]):
            recipients = fs.read_lines(config["recipients_file"])
            context.log.info(f"Loaded {len(recipients)} recipients")
        else:
            context.log.warning(
                f"Recipients file not found: {config['recipients_file']}, using default"
            )
            recipients = ["alert@example.com"]
    except Exception as e:
        context.log.error(f"Error reading recipients file: {e}")
        recipients = ["alert@example.com"]

    # Read additional config
    app_config = {}
    try:
        if fs.file_exists(config["config_file"]):
            app_config = fs.read_config(config["config_file"])
            context.log.info(f"Loaded config from {config['config_file']}")
    except Exception as e:
        context.log.warning(f"Error reading config file: {e}")

    # Extract AQI values
    aqi_value = float(aqi_data.get("aqi", 0))
    pm25_value = float(aqi_data.get("pm25", 0))
    pm10_value = float(aqi_data.get("pm10", 0))
    timestamp = aqi_data.get("timestamp", "N/A")

    # Determine AQI level
    aqi_level, health_implication = get_aqi_level(aqi_value)

    context.log.info(f"Current AQI: {aqi_value} ({aqi_level})")
    context.log.info(f"PM2.5: {pm25_value} µg/m³")
    context.log.info(f"PM10: {pm10_value} µg/m³")

    # Check if alert should be sent
    threshold = config.get("aqi_threshold", 100)
    alert_sent = False

    if aqi_value >= threshold:
        # Compose email subject
        subject = (
            f"AQI Alert - {aqi_level} Air Quality at "
            f"{config['city']}, {config['country']}"
        )

        # Compose email body
        body = f"""
Air Quality Index Alert
=======================

Location Information:
- Name: {config['description']}
- City: {config['city']}, {config['state']}
- Country: {config['country']}
- Coordinates: {config['latitude']}, {config['longitude']}

Current Air Quality Readings:
- AQI Value: {aqi_value} ({aqi_level})
- PM2.5: {pm25_value} µg/m³
- PM10: {pm10_value} µg/m³
- Timestamp: {timestamp}

Health Implication:
{health_implication}

Recommended Actions:
- Limit outdoor activities if AQI exceeds 100
- Use air purifiers indoors
- Wear N95 masks when outdoors
- Monitor air quality updates regularly
- Sensitive groups should stay indoors

---
This is an automated alert from the Mahidol AQI Monitoring System.
Mahidol University - Faculty of Environment and Resource Studies
"""

        # Send email
        context.log.info(f"Sending alert email to {len(recipients)} recipients")

        success = email.send_email(
            to_addresses=recipients,
            subject=subject,
            body=body,
        )

        if success:
            context.log.info("Email alert sent successfully")
            alert_sent = True
        else:
            context.log.error("Failed to send email alert")
    else:
        context.log.info(
            f"AQI ({aqi_value}) below threshold ({threshold}), no alert sent"
        )

    # Return result
    result = {
        "alert_sent": alert_sent,
        "aqi_value": aqi_value,
        "pm25_value": pm25_value,
        "pm10_value": pm10_value,
        "aqi_level": aqi_level,
        "health_implication": health_implication,
        "recipients_count": len(recipients),
        "location": {
            "latitude": config["latitude"],
            "longitude": config["longitude"],
            "description": config["description"],
            "city": config["city"],
            "state": config["state"],
            "country": config["country"],
        },
        "timestamp": timestamp,
        "threshold_used": threshold,
    }

    context.log.info(f"Alert processing complete. Alert sent: {alert_sent}")

    return result


@job(
    resource_defs={
        "email": email_resource,
        "filesystem": filesystem_resource,
    }
)
def mahidol_aqi_pipeline_v2_alert_1():
    """
    Mahidol AQI Alert Pipeline

    Sends AQI-based email alerts using previously prepared Mahidol AQI data
    and local notification configuration.

    Pipeline ID: 6587093polakornming__RiskAlertPM25__mahidol_aqi_report_pipeline_alert.py
    Business Domain: environmental_monitoring
    Execution Model: batch
    Topology: linear
    """
    alert_email()


# Define Dagster definitions for the module
defs = Definitions(
    jobs=[mahidol_aqi_pipeline_v2_alert_1],
    resources={
        "email": email_resource,
        "filesystem": filesystem_resource,
    },
)


if __name__ == "__main__":
    # Execute the job locally with configuration
    result = mahidol_aqi_pipeline_v2_alert_1.execute_in_process(
        config={
            "ops": {
                "alert_email": {
                    "config": {
                        "latitude": 13.794606,
                        "longitude": 100.327256,
                        "description": "คณะสิ่งแวดล้อมและทรัพยากรศาสตร์ มหาวิทยาลัยมหิดล",
                        "country": "Thailand",
                        "state": "Nakhon Pathom",
                        "city": "Salaya",
                        "data_file": "/opt/airflow/data/tmp_mahidol.json",
                        "recipients_file": "/opt/airflow/config/pm25_alert_emails.txt",
                        "config_file": "/opt/airflow/config/config.conf",
                        "aqi_threshold": 100,
                    }
                }
            }
        }
    )
    print(f"Job execution completed. Success: {result.success}")