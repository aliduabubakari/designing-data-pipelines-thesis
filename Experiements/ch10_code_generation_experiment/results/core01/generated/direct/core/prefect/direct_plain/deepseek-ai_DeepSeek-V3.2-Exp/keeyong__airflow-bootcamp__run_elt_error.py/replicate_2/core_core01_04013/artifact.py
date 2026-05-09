from prefect import flow, task
from prefect.tasks import task_input_hash
from datetime import datetime, timedelta
import snowflake.connector
import requests
import time
from typing import Optional, Dict, Any
import subprocess
import json

# Task for running CTAS operation
@task(cache_key_fn=task_input_hash, retries=2, retry_delay_seconds=10)
def run_ctas_mau_summary(schema: str = "analytics", table: str = "mau_summary") -> bool:
    """
    Create or replace analytics table using CTAS with validation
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
        # Connect to Snowflake
        # In production, use Prefect Blocks for credentials
        conn = snowflake.connector.connect(
            user='your_username',
            password='your_password',
            account='your_account',
            warehouse='your_warehouse',
            database='your_database',
            schema=schema
        )
        
        cursor = conn.cursor()
        cursor.execute(sql)
        cursor.close()
        conn.close()
        
        print(f"Successfully created/replaced table {schema}.{table}")
        return True
        
    except Exception as e:
        print(f"Error creating table {schema}.{table}: {str(e)}")
        return False

# Task for data validation
@task
def validate_mau_summary_data() -> bool:
    """
    Validate the data in the mau_summary table
    """
    try:
        # Connect to Snowflake
        conn = snowflake.connector.connect(
            user='your_username',
            password='your_password',
            account='your_account',
            warehouse='your_warehouse',
            database='your_database',
            schema='analytics'
        )
        
        cursor = conn.cursor()
        
        # Check if table exists and has data
        cursor.execute("SELECT COUNT(*) FROM analytics.mau_summary")
        count_result = cursor.fetchone()
        
        cursor.execute("SELECT COUNT(DISTINCT month) FROM analytics.mau_summary")
        distinct_months = cursor.fetchone()
        
        cursor.close()
        conn.close()
        
        if count_result[0] > 0 and distinct_months[0] > 0:
            print(f"Data validation passed: {count_result[0]} rows, {distinct_months[0]} distinct months")
            return True
        else:
            print(f"Data validation failed: {count_result[0]} rows, {distinct_months[0]} distinct months")
            return False
            
    except Exception as e:
        print(f"Error during data validation: {str(e)}")
        return False

# Task for sending Slack notification
@task
def send_slack_notification(success: bool, error_message: Optional[str] = None) -> bool:
    """
    Send Slack alert on success or failure
    """
    webhook_url = "https://hooks.slack.com/services/YOUR/WEBHOOK/URL"
    
    if success:
        message = {
            "text": f"✅ ELT Pipeline Successfully Completed\n*Time:* {datetime.now().strftime('%Y-%m-%d %H:%M:%S')}\n*Table:* analytics.mau_summary\n*Status:* Data validated and ready for use"
        }
    else:
        message = {
            "text": f"❌ ELT Pipeline Failed\n*Time:* {datetime.now().strftime('%Y-%m-%d %H:%M:%S')}\n*Table:* analytics.mau_summary\n*Error:* {error_message if error_message else 'Unknown error'}\n*Action Required:* Please check the pipeline logs"
        }
    
    try:
        response = requests.post(
            webhook_url,
            data=json.dumps(message),
            headers={'Content-Type': 'application/json'}
        )
        
        if response.status_code == 200:
            print("Slack notification sent successfully")
            return True
        else:
            print(f"Failed to send Slack notification: {response.status_code}")
            return False
            
    except Exception as e:
        print(f"Error sending Slack notification: {str(e)}")
        return False

# Task for logging final status
@task
def log_pipeline_status(success: bool, ctas_success: bool, validation_success: bool) -> Dict[str, Any]:
    """
    Log the final pipeline status
    """
    status = {
        "timestamp": datetime.now().isoformat(),
        "overall_success": success,
        "ctas_operation_success": ctas_success,
        "data_validation_success": validation_success,
        "pipeline_name": "RunELT_Alert",
        "table_processed": "analytics.mau_summary"
    }
    
    print(f"Pipeline Status: {json.dumps(status, indent=2)}")
    return status

@flow(name="RunELT_Alert")
def run_elt_alert():
    """
    Builds ELT tables using SQL CTAS with Snowflake, validates data, 
    and sends Slack alerts on failures
    """
    
    print("Starting ELT Pipeline: RunELT_Alert")
    print(f"Execution started at: {datetime.now().isoformat()}")
    
    # Step 1: Run CTAS operation
    print("Step 1: Running CTAS operation for mau_summary table...")
    ctas_success = run_ctas_mau_summary()
    
    if not ctas_success:
        error_msg = "CTAS operation failed"
        print(error_msg)
        notification_sent = send_slack_notification.submit(False, error_msg)
        log_pipeline_status.submit(False, ctas_success, False)
        return False
    
    # Step 2: Validate data
    print("Step 2: Validating data in mau_summary table...")
    validation_success = validate_mau_summary_data()
    
    if not validation_success:
        error_msg = "Data validation failed"
        print(error_msg)
        notification_sent = send_slack_notification.submit(False, error_msg)
        log_pipeline_status.submit(False, ctas_success, validation_success)
        return False
    
    # Step 3: Send success notification
    print("Step 3: Sending success notification...")
    notification_sent = send_slack_notification.submit(True, None)
    
    # Step 4: Log final status
    print("Step 4: Logging pipeline status...")
    final_status = log_pipeline_status.submit(True, ctas_success, validation_success)
    
    print("ELT Pipeline completed successfully!")
    return True

if __name__ == "__main__":
    # Schedule: cron @daily starting 2025-01-10, no catchup
    # Deployment scheduling would be configured via:
    # prefect deployment build ./run_elt_error.py:run_elt_alert -n daily-elt \
    #     --cron "0 0 * * *" --timezone "UTC" \
    #     --skip-upload --apply
    
    run_elt_alert()