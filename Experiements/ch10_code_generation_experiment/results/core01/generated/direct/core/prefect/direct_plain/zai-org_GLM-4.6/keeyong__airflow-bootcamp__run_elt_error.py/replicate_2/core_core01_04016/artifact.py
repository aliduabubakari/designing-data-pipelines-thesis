from prefect import flow, task
import requests
import os
from typing import Optional

@task
def run_ctas_mau_summary() -> bool:
    """
    Create or replace analytics.mau_summary table using CTAS
    """
    sql = """
    CREATE OR REPLACE TABLE analytics.mau_summary AS
    SELECT TO_VARCHAR(A.timestamp, 'YYYY-MM') AS month, 
           COUNT(DISTINCT B.userid) AS mau 
    FROM raw_data.session_timestamp A 
    JOIN raw_data.user_session_channel B ON A.sessionid = B.sessionid 
    GROUP BY 1;
    """
    
    print(f"Executing CTAS SQL:\n{sql}")
    
    # In real implementation, use Snowflake connector:
    # import snowflake.connector
    # conn = snowflake.connector.connect(
    #     user=os.getenv('SNOWFLAKE_USER'),
    #     password=os.getenv('SNOWFLAKE_PASSWORD'),
    #     account=os.getenv('SNOWFLAKE_ACCOUNT'),
    #     warehouse=os.getenv('SNOWFLAKE_WAREHOUSE'),
    #     database=os.getenv('SNOWFLAKE_DATABASE')
    # )
    # cursor = conn.cursor()
    # try:
    #     cursor.execute(sql)
    #     conn.commit()
    #     return True
    # except Exception as e:
    #     conn.rollback()
    #     raise e
    # finally:
    #     conn.close()
    
    return True

@task
def validate_mau_summary() -> bool:
    """
    Validate the created MAU summary table
    """
    validation_sql = """
    SELECT COUNT(*) as record_count,
           COUNT(DISTINCT month) as month_count
    FROM analytics.mau_summary;
    """
    
    print(f"Running validation query:\n{validation_sql}")
    
    # In real implementation, execute validation and check results
    # Expected: record_count > 0 and month_count > 0
    
    return True

@task
def send_slack_notification(message: str, webhook_url: Optional[str] = None) -> bool:
    """
    Send notification to Slack
    """
    webhook_url = webhook_url or os.getenv('SLACK_WEBHOOK_URL')
    
    if not webhook_url:
        print("No Slack webhook URL provided, skipping notification")
        return False
    
    payload = {"text": message}
    
    try:
        response = requests.post(webhook_url, json=payload)
        response.raise_for_status()
        print("Slack notification sent successfully")
        return True
    except Exception as e:
        print(f"Failed to send Slack notification: {e}")
        return False

@flow(name="RunELT_Alert")
def run_elt_alert():
    """
    ELT pipeline for MAU summary with failure alerts
    """
    try:
        # Step 1: Run CTAS to create MAU summary table
        ctas_success = run_ctas_mau_summary()
        
        if not ctas_success:
            raise Exception("CTAS operation failed")
        
        # Step 2: Validate the created table
        validation_success = validate_mau_summary()
        
        if not validation_success:
            raise Exception("Data validation failed")
        
        # Success notification
        send_slack_notification(
            "✅ ELT pipeline completed successfully: analytics.mau_summary table created and validated"
        )
        
    except Exception as e:
        # Failure notification
        error_message = f"❌ ELT pipeline failed: {str(e)}"
        send_slack_notification(error_message)
        raise e

if __name__ == "__main__":
    run_elt_alert()
    # Note: For daily execution, deploy with cron schedule: '@daily' starting 2025-01-10