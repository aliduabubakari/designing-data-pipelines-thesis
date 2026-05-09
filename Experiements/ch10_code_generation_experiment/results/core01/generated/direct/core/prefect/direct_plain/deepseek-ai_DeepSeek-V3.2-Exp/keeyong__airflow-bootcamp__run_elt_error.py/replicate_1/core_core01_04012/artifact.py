import asyncio
from typing import Dict, Any, Optional
from prefect import flow, task
from prefect_snowflake.database import SnowflakeConnector
from prefect_snowflake.credentials import SnowflakeCredentials
import requests
import time
from datetime import datetime

@task(retries=2, retry_delay_seconds=10)
def run_ctas_mau_summary(snowflake_connector: SnowflakeConnector) -> Dict[str, Any]:
    """
    Create or replace analytics.mau_summary table using CTAS.
    """
    sql = """
    CREATE OR REPLACE TABLE analytics.mau_summary AS
    SELECT 
        TO_VARCHAR(A.timestamp, 'YYYY-MM') AS month,
        COUNT(DISTINCT B.userid) AS mau
    FROM raw_data.session_timestamp A
    JOIN raw_data.user_session_channel B
    ON A.sessionid = B.sessionid
    GROUP BY 1;
    """
    try:
        with snowflake_connector.get_connection() as connection:
            with connection.cursor() as cursor:
                cursor.execute(sql)
                result = cursor.fetchone()
        return {"status": "success", "message": "CTAS completed for analytics.mau_summary"}
    except Exception as e:
        return {"status": "failure", "message": str(e)}

@task(retries=2, retry_delay_seconds=10)
def validate_mau_summary(snowflake_connector: SnowflakeConnector) -> Dict[str, Any]:
    """
    Validate the newly created analytics.mau_summary table.
    """
    validation_sql = """
    SELECT 
        COUNT(*) as row_count,
        COUNT(DISTINCT month) as distinct_months,
        MIN(mau) as min_mau,
        MAX(mau) as max_mau
    FROM analytics.mau_summary;
    """
    try:
        with snowflake_connector.get_connection() as connection:
            with connection.cursor() as cursor:
                cursor.execute(validation_sql)
                result = cursor.fetchone()
                row_count, distinct_months, min_mau, max_mau = result
                
                validation_passed = True
                issues = []
                
                if row_count == 0:
                    validation_passed = False
                    issues.append("Table is empty")
                
                if distinct_months == 0:
                    validation_passed = False
                    issues.append("No distinct months found")
                
                if min_mau is None or max_mau is None:
                    validation_passed = False
                    issues.append("MAU values are null")
                
                return {
                    "status": "success" if validation_passed else "failure",
                    "validation_passed": validation_passed,
                    "row_count": row_count,
                    "distinct_months": distinct_months,
                    "min_mau": min_mau,
                    "max_mau": max_mau,
                    "issues": issues
                }
    except Exception as e:
        return {"status": "failure", "message": str(e), "validation_passed": False}

@task
def send_slack_notification(message: str, webhook_url: str) -> Dict[str, Any]:
    """
    Send notification to Slack via webhook.
    """
    payload = {
        "text": message,
        "username": "ELT Pipeline Bot",
        "icon_emoji": ":snowflake:"
    }
    
    try:
        response = requests.post(webhook_url, json=payload, timeout=10)
        response.raise_for_status()
        return {"status": "success", "response": response.text}
    except Exception as e:
        return {"status": "failure", "message": str(e)}

@flow(name="RunELT_Alert", log_prints=True)
def run_elt_alert(
    slack_webhook_url: str = "https://hooks.slack.com/services/YOUR/WEBHOOK/URL",
    snowflake_account: str = "your_account",
    snowflake_user: str = "your_user",
    snowflake_password: str = "your_password",
    snowflake_database: str = "your_database",
    snowflake_schema: str = "your_schema",
    snowflake_warehouse: str = "your_warehouse"
):
    """
    Main ELT flow that builds analytics.mau_summary table, validates data,
    and sends Slack alerts on failures.
    """
    
    # Initialize Snowflake connection
    credentials = SnowflakeCredentials(
        account=snowflake_account,
        user=snowflake_user,
        password=snowflake_password
    )
    
    snowflake_connector = SnowflakeConnector(
        credentials=credentials,
        database=snowflake_database,
        schema=snowflake_schema,
        warehouse=snowflake_warehouse
    )
    
    # Step 1: Run CTAS to create analytics.mau_summary
    ctas_result = run_ctas_mau_summary(snowflake_connector)
    
    if ctas_result["status"] == "failure":
        error_msg = f"❌ CTAS failed: {ctas_result['message']}"
        slack_result = send_slack_notification(error_msg, slack_webhook_url)
        print(error_msg)
        return {"ctas_result": ctas_result, "slack_alert": slack_result}
    
    print("✅ CTAS completed successfully")
    
    # Step 2: Validate the created table
    validation_result = validate_mau_summary(snowflake_connector)
    
    if validation_result["status"] == "failure" or not validation_result.get("validation_passed", False):
        issues = validation_result.get("issues", ["Unknown validation error"])
        error_msg = f"❌ Data validation failed: {', '.join(issues)}"
        slack_result = send_slack_notification(error_msg, slack_webhook_url)
        print(error_msg)
        return {"ctas_result": ctas_result, "validation_result": validation_result, "slack_alert": slack_result}
    
    print("✅ Data validation passed")
    
    # Success notification
    success_msg = f"✅ ELT pipeline completed successfully at {datetime.now().isoformat()}"
    slack_result = send_slack_notification(success_msg, slack_webhook_url)
    
    return {
        "ctas_result": ctas_result,
        "validation_result": validation_result,
        "slack_alert": slack_result
    }

if __name__ == "__main__":
    # Deployment scheduling: cron @daily starting 2025-01-10, catchup=False
    run_elt_alert()