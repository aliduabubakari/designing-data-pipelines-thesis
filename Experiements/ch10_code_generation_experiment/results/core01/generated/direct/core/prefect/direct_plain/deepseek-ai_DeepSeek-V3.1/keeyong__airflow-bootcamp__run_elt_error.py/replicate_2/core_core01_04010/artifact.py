from prefect import flow, task
from prefect_snowflake.database import SnowflakeConnector
import requests
import time
from typing import Optional

@task
def runCTAS_mau_summary():
    """
    Create or replace analytics table using CTAS with validation
    """
    sql_query = """
    CREATE OR REPLACE TABLE analytics.mau_summary AS
    SELECT 
        TO_VARCHAR(A.timestamp, 'YYYY-MM') AS month, 
        COUNT(DISTINCT B.userid) AS mau 
    FROM raw_data.session_timestamp A 
    JOIN raw_data.user_session_channel B ON A.sessionid = B.sessionid 
    GROUP BY 1;
    """
    
    connector = SnowflakeConnector.load("snowflake-connector")
    with connector.get_connection() as connection:
        with connection.cursor() as cursor:
            cursor.execute(sql_query)
    
    return "CTAS operation completed"

@task
def validate_data():
    """
    Validate the data in the created table
    """
    validation_query = "SELECT COUNT(*) FROM analytics.mau_summary;"
    
    connector = SnowflakeConnector.load("snowflake-connector")
    with connector.get_connection() as connection:
        with connection.cursor() as cursor:
            cursor.execute(validation_query)
            result = cursor.fetchone()
            
    if result[0] > 0:
        return True
    else:
        return False

@task
def send_slack_alert(success: bool, error_message: Optional[str] = None):
    """
    Send Slack alert on failure
    """
    # Replace with actual Slack webhook URL
    webhook_url = "https://hooks.slack.com/services/YOUR/WEBHOOK/URL"
    
    if success:
        message = {"text": "✅ ELT pipeline completed successfully!"}
    else:
        message = {"text": f"❌ ELT pipeline failed: {error_message}"}
    
    response = requests.post(webhook_url, json=message)
    response.raise_for_status()

@flow
def run_elt_alert():
    """
    Main ELT pipeline flow with data validation and alerting
    """
    try:
        # Run CTAS operation
        ctas_result = runCTAS_mau_summary()
        
        # Validate data
        validation_result = validate_data()
        
        if validation_result:
            send_slack_alert(success=True)
            return "Pipeline completed successfully"
        else:
            raise Exception("Data validation failed - empty result set")
            
    except Exception as e:
        send_slack_alert(success=False, error_message=str(e))
        raise

if __name__ == "__main__":
    # Schedule: cron @daily starting 2025-01-10, no catchup
    run_elt_alert()