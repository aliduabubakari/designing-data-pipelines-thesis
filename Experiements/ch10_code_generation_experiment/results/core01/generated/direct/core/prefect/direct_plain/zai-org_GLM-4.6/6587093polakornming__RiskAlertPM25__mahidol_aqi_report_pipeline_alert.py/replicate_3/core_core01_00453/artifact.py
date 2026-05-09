import json
import smtplib
from email.mime.text import MIMEText
from email.mime.multipart import MIMEMultipart
from pathlib import Path
from typing import Dict, List, Any

from prefect import flow, task


@task
def alert_email(
    latitude: float = 13.794606,
    longitude: float = 100.327256,
    description: str = "คณะสิ่งแวดล้อมและทรัพยากรศาสตร์ มหาวิทยาลัยมหิดล",
    country: str = "Thailand",
    state: str = "Nakhon Pathom",
    city: str = "Salaya"
) -> Dict[str, Any]:
    """
    Send email alerts based on AQI values in the prepared Mahidol dataset.
    
    Args:
        latitude: Location latitude
        longitude: Location longitude
        description: Location description in Thai
        country: Country name
        state: State/province name
        city: City name
        
    Returns:
        Dict containing alert status and details
    """
    # File paths
    aqi_data_path = Path("/opt/airflow/data/tmp_mahidol.json")
    emails_path = Path("/opt/airflow/config/pm25_alert_emails.txt")
    config_path = Path("/opt/airflow/config/config.conf")
    
    # Read AQI data
    try:
        with open(aqi_data_path, 'r', encoding='utf-8') as f:
            aqi_data = json.load(f)
    except FileNotFoundError:
        return {"status": "error", "message": f"AQI data file not found: {aqi_data_path}"}
    except json.JSONDecodeError:
        return {"status": "error", "message": f"Invalid JSON in AQI data file: {aqi_data_path}"}
    
    # Read email recipients
    try:
        with open(emails_path, 'r', encoding='utf-8') as f:
            email_recipients = [line.strip() for line in f if line.strip()]
    except FileNotFoundError:
        return {"status": "error", "message": f"Email list file not found: {emails_path}"}
    
    # Read configuration (assuming simple key=value format)
    config = {}
    try:
        with open(config_path, 'r', encoding='utf-8') as f:
            for line in f:
                if '=' in line and not line.strip().startswith('#'):
                    key, value = line.strip().split('=', 1)
                    config[key.strip()] = value.strip()
    except FileNotFoundError:
        return {"status": "error", "message": f"Config file not found: {config_path}"}
    
    # Extract AQI values and check thresholds
    # Assuming AQI data structure contains PM2.5 values
    pm25_value = aqi_data.get("pm25", 0)
    aqi_value = aqi_data.get("aqi", 0)
    
    # Default alert thresholds (can be overridden in config)
    pm25_threshold = float(config.get("PM25_ALERT_THRESHOLD", 35.0))
    aqi_threshold = float(config.get("AQI_ALERT_THRESHOLD", 100.0))
    
    # Determine if alert is needed
    alert_needed = pm25_value > pm25_threshold or aqi_value > aqi_threshold
    
    result = {
        "status": "success",
        "alert_sent": False,
        "pm25_value": pm25_value,
        "aqi_value": aqi_value,
        "pm25_threshold": pm25_threshold,
        "aqi_threshold": aqi_threshold,
        "location": {
            "latitude": latitude,
            "longitude": longitude,
            "description": description,
            "country": country,
            "state": state,
            "city": city
        }
    }
    
    if not alert_needed:
        result["message"] = "No alert needed - values below thresholds"
        return result
    
    # Send email alert
    try:
        # Email configuration from config file
        smtp_server = config.get("SMTP_SERVER", "smtp.gmail.com")
        smtp_port = int(config.get("SMTP_PORT", 587))
        smtp_username = config.get("SMTP_USERNAME", "")
        smtp_password = config.get("SMTP_PASSWORD", "")
        sender_email = config.get("SENDER_EMAIL", smtp_username)
        
        if not smtp_username or not smtp_password:
            return {"status": "error", "message": "SMTP credentials not configured"}
        
        # Create email message
        msg = MIMEMultipart()
        msg['From'] = sender_email
        msg['To'] = ", ".join(email_recipients)
        msg['Subject'] = f"🚨 AQI Alert: {city}, {state} - PM2.5: {pm25_value}, AQI: {aqi_value}"
        
        # Email body
        body = f"""
        Air Quality Alert - {description}
        
        Location: {city}, {state}, {country}
        Coordinates: {latitude}, {longitude}
        
        Current Measurements:
        - PM2.5: {pm25_value} μg/m³ (Threshold: {pm25_threshold} μg/m³)
        - AQI: {aqi_value} (Threshold: {aqi_threshold})
        
        This is an automated alert from the Mahidol AQI Monitoring System.
        
        Please take necessary precautions if you are in this area.
        """
        
        msg.attach(MIMEText(body, 'plain'))
        
        # Send email
        with smtplib.SMTP(smtp_server, smtp_port) as server:
            server.starttls()
            server.login(smtp_username, smtp_password)
            server.send_message(msg)
        
        result["alert_sent"] = True
        result["recipients"] = email_recipients
        result["message"] = f"Alert sent to {len(email_recipients)} recipients"
        
    except Exception as e:
        result["status"] = "error"
        result["message"] = f"Failed to send email: {str(e)}"
    
    return result


@flow(
    name="mahidol_aqi_pipeline_v2_alert_1",
    description="Send AQI-based email alerts using previously prepared Mahidol AQI data"
)
def mahidol_aqi_alert_pipeline() -> Dict[str, Any]:
    """
    Main pipeline flow for Mahidol AQI alerting.
    
    Returns:
        Dict containing pipeline execution results
    """
    # Execute the alert email task
    alert_result = alert_email.submit()
    
    # Get the result
    return alert_result.result()


if __name__ == "__main__":
    # For local execution
    # Note: For production, deploy this flow and configure scheduling manually
    mahidol_aqi_alert_pipeline()