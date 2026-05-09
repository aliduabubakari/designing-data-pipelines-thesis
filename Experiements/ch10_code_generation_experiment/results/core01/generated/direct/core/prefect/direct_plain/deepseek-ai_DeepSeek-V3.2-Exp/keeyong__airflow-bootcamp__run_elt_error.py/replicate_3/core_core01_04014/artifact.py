from prefect import flow, task
from prefect.tasks import task_input_hash
from datetime import datetime, timedelta
import snowflake.connector
import requests
import time
from typing import Optional, Dict, Any
import logging

# Configure logging
logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)

@task(retries=3, retry_delay_seconds=10, cache_key_fn=task_input_hash)
def run_ctas_mau_summary() -> bool:
    """
    Create or replace analytics.mau_summary table using CTAS operation.
    """
    try:
        # Snowflake connection parameters - replace with your actual credentials
        # In production, use Prefect blocks or environment variables
        conn_params = {
            'user': 'your_username',
            'password': 'your_password',
            'account': 'your_account',
            'warehouse': 'your_warehouse',
            'database': 'your_database',
            'schema': 'analytics'
        }
        
        # Connect to Snowflake
        conn = snowflake.connector.connect(**conn_params)
        cursor = conn.cursor()
        
        # CTAS SQL statement
        ctas_sql = """
        CREATE OR REPLACE TABLE analytics.mau_summary AS
        SELECT 
            TO_VARCHAR(A.timestamp, 'YYYY-MM') AS month,
            COUNT(DISTINCT B.userid) AS mau
        FROM raw_data.session_timestamp A
        JOIN raw_data.user_session_channel B 
            ON A.sessionid = B.sessionid
        GROUP BY 1
        ORDER BY 1;
        """
        
        # Execute CTAS
        cursor.execute(ctas_sql)
        
        # Verify table creation
        verify_sql = """
        SELECT COUNT(*) as row_count 
        FROM analytics.mau_summary;
        """
        cursor.execute(verify_sql)
        result = cursor.fetchone()
        
        logger.info(f"CTAS completed successfully. Created {result[0]} rows in analytics.mau_summary")
        
        # Clean up
        cursor.close()
        conn.close()
        
        return True
        
    except Exception as e:
        logger.error(f"CTAS operation failed: {str(e)}")
        raise

@task(retries=2, retry_delay_seconds=5)
def validate_mau_summary_data() -> bool:
    """
    Validate the data in the mau_summary table.
    """
    try:
        # Snowflake connection parameters
        conn_params = {
            'user': 'your_username',
            'password': 'your_password',
            'account': 'your_account',
            'warehouse': 'your_warehouse',
            'database': 'your_database',
            'schema': 'analytics'
        }
        
        # Connect to Snowflake
        conn = snowflake.connector.connect(**conn_params)
        cursor = conn.cursor()
        
        # Basic validation checks
        validation_checks = [
            ("Check for NULL months", "SELECT COUNT(*) FROM analytics.mau_summary WHERE month IS NULL"),
            ("Check for negative MAU values", "SELECT COUNT(*) FROM analytics.mau_summary WHERE mau < 0"),
            ("Check for duplicate months", """
                SELECT month, COUNT(*) as count 
                FROM analytics.mau_summary 
                GROUP BY month 
                HAVING COUNT(*) > 1
            """),
            ("Check data recency", """
                SELECT MAX(month) as latest_month 
                FROM analytics.mau_summary
            """)
        ]
        
        all_passed = True
        validation_results = []
        
        for check_name, sql_query in validation_checks:
            cursor.execute(sql_query)
            result = cursor.fetchone()
            
            if "NULL" in check_name or "negative" in check_name:
                if result[0] > 0:
                    all_passed = False
                    validation_results.append(f"FAILED: {check_name} - Found {result[0]} issues")
                else:
                    validation_results.append(f"PASSED: {check_name}")
            elif "duplicate" in check_name:
                if result[0] > 0:
                    all_passed = False
                    validation_results.append(f"FAILED: {check_name} - Found {result[0]} duplicates")
                else:
                    validation_results.append(f"PASSED: {check_name}")
            else:
                validation_results.append(f"Latest month: {result[0]}")
        
        # Log validation results
        for result in validation_results:
            logger.info(result)
        
        cursor.close()
        conn.close()
        
        return all_passed
        
    except Exception as e:
        logger.error(f"Data validation failed: {str(e)}")
        raise

@task
def send_slack_alert(success: bool, error_message: Optional[str] = None) -> bool:
    """
    Send Slack alert based on pipeline execution status.
    """
    try:
        # Slack webhook URL - replace with your actual webhook
        # In production, use Prefect blocks or environment variables
        webhook_url = "https://hooks.slack.com/services/YOUR/WEBHOOK/URL"
        
        if success:
            message = {
                "text": "✅ *ELT Pipeline Success*",
                "blocks": [
                    {
                        "type": "header",
                        "text": {
                            "type": "plain_text",
                            "text": "✅ ELT Pipeline Success"
                        }
                    },
                    {
                        "type": "section",
                        "text": {
                            "type": "mrkdwn",
                            "text": f"*Pipeline:* RunELT_Alert\n*Status:* Completed successfully\n*Time:* {datetime.now().strftime('%Y-%m-%d %H:%M:%S')}\n*Table:* analytics.mau_summary"
                        }
                    }
                ]
            }
        else:
            message = {
                "text": "❌ *ELT Pipeline Failure*",
                "blocks": [
                    {
                        "type": "header",
                        "text": {
                            "type": "plain_text",
                            "text": "❌ ELT Pipeline Failure"
                        }
                    },
                    {
                        "type": "section",
                        "text": {
                            "type": "mrkdwn",
                            "text": f"*Pipeline:* RunELT_Alert\n*Status:* Failed\n*Time:* {datetime.now().strftime('%Y-%m-%d %H:%M:%S')}\n*Error:* {error_message or 'Unknown error'}"
                        }
                    },
                    {
                        "type": "section",
                        "text": {
                            "type": "mrkdwn",
                            "text": "*Action Required:* Please check the pipeline logs and investigate the issue."
                        }
                    }
                ]
            }
        
        # Send the Slack message
        response = requests.post(
            webhook_url,
            json=message,
            headers={'Content-Type': 'application/json'}
        )
        
        if response.status_code == 200:
            logger.info(f"Slack alert sent successfully. Success: {success}")
            return True
        else:
            logger.error(f"Failed to send Slack alert. Status code: {response.status_code}")
            return False
            
    except Exception as e:
        logger.error(f"Error sending Slack alert: {str(e)}")
        return False

@flow(name="RunELT_Alert", log_prints=True)
def run_elt_alert():
    """
    Main ELT pipeline flow that builds analytics tables and sends alerts.
    """
    logger.info("Starting RunELT_Alert pipeline")
    
    try:
        # Step 1: Run CTAS to create mau_summary table
        ctas_success = run_ctas_mau_summary()
        
        if not ctas_success:
            error_msg = "CTAS operation failed"
            send_slack_alert(success=False, error_message=error_msg)
            raise Exception(error_msg)
        
        # Step 2: Validate the data
        validation_success = validate_mau_summary_data()
        
        if not validation_success:
            error_msg = "Data validation failed"
            send_slack_alert(success=False, error_message=error_msg)
            raise Exception(error_msg)
        
        # Step 3: Send success notification
        alert_sent = send_slack_alert(success=True)
        
        if alert_sent:
            logger.info("Pipeline completed successfully with Slack notification")
        else:
            logger.warning("Pipeline completed but Slack notification failed")
        
        return True
        
    except Exception as e:
        logger.error(f"Pipeline failed with error: {str(e)}")
        # Ensure failure alert is sent even if pipeline crashes
        try:
            send_slack_alert(success=False, error_message=str(e))
        except:
            logger.error("Failed to send failure alert")
        raise

if __name__ == "__main__":
    # Local execution
    run_elt_alert()
    
    # Deployment scheduling comment:
    # To deploy with daily schedule: 
    # prefect deployment build run_elt_alert.py:run_elt_alert -n "daily-elt" --cron "0 0 * * *" --timezone "UTC"
    # Schedule: Daily at midnight UTC, starting from 2025-01-10, no catchup