"""
Prefect 2.x Flow: RunELT_Alert
Purpose: Builds ELT tables using SQL CTAS with Snowflake, validates data,
         and sends Slack alerts on failures
Pipeline ID: keeyong__airflow-bootcamp__run_elt_error.py
"""

from prefect import flow, task, get_run_logger
from typing import Optional
import os

# Snowflake connection parameters (use environment variables or Prefect blocks)
SNOWFLAKE_ACCOUNT = os.getenv("SNOWFLAKE_ACCOUNT", "account")
SNOWFLAKE_USER = os.getenv("SNOWFLAKE_USER", "user")
SNOWFLAKE_PASSWORD = os.getenv("SNOWFLAKE_PASSWORD", "password")
SNOWFLAKE_DATABASE = os.getenv("SNOWFLAKE_DATABASE", "database")
SNOWFLAKE_WAREHOUSE = os.getenv("SNOWFLAKE_WAREHOUSE", "warehouse")
SNOWFLAKE_ROLE = os.getenv("SNOWFLAKE_ROLE", "role")

# Slack webhook URL for notifications
SLACK_WEBHOOK_URL = os.getenv(
    "SLACK_WEBHOOK_URL",
    "https://hooks.slack.com/services/TXXXXXXXX/BXXXXXXXX/XXXXXXXXXXXXXXXXXXXXXXXX"
)


def get_snowflake_connection():
    """Create and return a Snowflake database connection."""
    import snowflake.connector
    
    return snowflake.connector.connect(
        account=SNOWFLAKE_ACCOUNT,
        user=SNOWFLAKE_USER,
        password=SNOWFLAKE_PASSWORD,
        database=SNOWFLAKE_DATABASE,
        warehouse=SNOWFLAKE_WAREHOUSE,
        role=SNOWFLAKE_ROLE
    )


@task(name="run_ctas_mau_summary", retries=2, retry_delay_seconds=60)
def run_ctas_mau_summary(
    schema: str = "analytics",
    table: str = "mau_summary",
    sql: Optional[str] = None
) -> dict:
    """
    Create or replace analytics table using CTAS (Create Table As Select).
    
    Mechanism: sql_query - Execute SQL against Snowflake database.
    
    Args:
        schema: Target schema name
        table: Target table name
        sql: SELECT statement for CTAS
    
    Returns:
        dict: Result containing status, table name, and row count
    """
    logger = get_run_logger()
    
    default_sql = """
        SELECT 
            TO_VARCHAR(A.timestamp, 'YYYY-MM') AS month, 
            COUNT(DISTINCT B.userid) AS mau 
        FROM raw_data.session_timestamp A 
        JOIN raw_data.user_session_channel B 
            ON A.sessionid = B.sessionid 
        GROUP BY 1
    """
    
    select_sql = sql or default_sql
    
    try:
        conn = get_snowflake_connection()
        cursor = conn.cursor()
        
        # Execute CTAS statement
        ctas_sql = f"CREATE OR REPLACE TABLE {schema}.{table} AS {select_sql}"
        logger.info(f"Executing CTAS for {schema}.{table}")
        cursor.execute(ctas_sql)
        
        # Get row count for validation
        count_sql = f"SELECT COUNT(*) FROM {schema}.{table}"
        cursor.execute(count_sql)
        row_count = cursor.fetchone()[0]
        
        cursor.close()
        conn.close()
        
        logger.info(f"Successfully created {schema}.{table} with {row_count} rows")
        
        return {
            "status": "success",
            "table": f"{schema}.{table}",
            "row_count": row_count
        }
        
    except Exception as e:
        logger.error(f"CTAS execution failed: {str(e)}")
        raise


@task(name="validate_mau_summary_data")
def validate_mau_summary_data(table_name: str = "analytics.mau_summary") -> dict:
    """
    Validate the created table has data and expected structure.
    
    Args:
        table_name: Fully qualified table name
    
    Returns:
        dict: Validation result with status and any issues found
    """
    logger = get_run_logger()
    
    try:
        conn = get_snowflake_connection()
        cursor = conn.cursor()
        
        # Check row count
        cursor.execute(f"SELECT COUNT(*) FROM {table_name}")
        row_count = cursor.fetchone()[0]
        
        # Check for NULL values in month column
        cursor.execute(f"SELECT COUNT(*) FROM {table_name} WHERE month IS NULL")
        null_count = cursor.fetchone()[0]
        
        # Verify expected columns exist
        cursor.execute(f"DESCRIBE TABLE {table_name}")
        columns = [row[0].upper() for row in cursor.fetchall()]
        
        expected_columns = ["MONTH", "MAU"]
        missing_columns = [col for col in expected_columns if col not in columns]
        
        cursor.close()
        conn.close()
        
        # Perform validation checks
        is_valid = True
        issues = []
        
        if row_count == 0:
            is_valid = False
            issues.append("Table contains zero rows")
        
        if null_count > 0:
            is_valid = False
            issues.append(f"Found {null_count} rows with NULL month values")
        
        if missing_columns:
            is_valid = False
            issues.append(f"Missing expected columns: {missing_columns}")
        
        if is_valid:
            logger.info(f"Validation passed for {table_name}: {row_count} rows")
        else:
            logger.warning(f"Validation failed for {table_name}: {issues}")
        
        return {
            "status": "success" if is_valid else "failed",
            "is_valid": is_valid,
            "row_count": row_count,
            "issues": issues
        }
        
    except Exception as e:
        logger.error(f"Validation query failed: {str(e)}")
        return {
            "status": "error",
            "is_valid": False,
            "row_count": 0,
            "issues": [str(e)]
        }


@task(name="send_slack_alert")
def send_slack_alert(
    message: str,
    status: str = "info",
    webhook_url: Optional[str] = None
) -> bool:
    """
    Send notification to Slack via webhook.
    
    Mechanism: http_request - Perform HTTP POST to Slack webhook.
    
    Args:
        message: Message content to send
        status: Status level (info, warning, error)
        webhook_url: Slack webhook URL
    
    Returns:
        bool: True if notification sent successfully
    """
    logger = get_run_logger()
    
    import requests
    
    webhook = webhook_url or SLACK_WEBHOOK_URL
    
    # Color coding based on status severity
    color_map = {
        "info": "#36a64f",
        "warning": "#ff9900",
        "error": "#dc3545"
    }
    
    payload = {
        "attachments": [
            {
                "color": color_map.get(status, "#808080"),
                "text": message,
                "fields": [
                    {"title": "Pipeline", "value": "RunELT_Alert", "short": True},
                    {"title": "Status", "value": status.upper(), "short": True}
                ]
            }
        ]
    }
    
    try:
        response = requests.post(webhook, json=payload, timeout=30)
        response.raise_for_status()
        logger.info(f"Slack notification sent successfully: {status}")
        return True
    except Exception as e:
        logger.error(f"Failed to send Slack notification: {str(e)}")
        return False


@flow(
    name="RunELT_Alert",
    description="Builds ELT tables using SQL CTAS with Snowflake, validates data, and sends Slack alerts on failures",
    retries=1,
    retry_delay_seconds=300
)
def run_elt_alert(
    schema: str = "analytics",
    table: str = "mau_summary",
    sql: Optional[str] = None
) -> dict:
    """
    Main flow for ELT processing with CTAS and validation.
    
    Processes tables sequentially with data validation and failure alerts.
    
    Args:
        schema: Target schema name (default: analytics)
        table: Target table name (default: mau_summary)
        sql: Custom SELECT statement for CTAS (optional)
    
    Returns:
        dict: Flow execution result
    """
    logger = get_run_logger()
    logger.info("Starting RunELT_Alert flow")
    
    try:
        # Step 1: Execute CTAS to create/update the analytics table
        ctas_result = run_ctas_mau_summary(
            schema=schema,
            table=table,
            sql=sql
        )
        
        # Step 2: Validate the created table
        validation_result = validate_mau_summary_data(
            table_name=f"{schema}.{table}"
        )
        
        # Step 3: Handle validation failures
        if not validation_result.get("is_valid", False):
            issues = validation_result.get("issues", ["Unknown validation failure"])
            error_message = (
                f"ELT validation failed for {schema}.{table}:\n"
                + "\n".join(f"- {issue}" for issue in issues)
            )
            
            # Send failure notification to Slack
            send_slack_alert(
                message=error_message,
                status="error"
            )
            
            raise Exception(error_message)
        
        # Step 4: Send success notification
        send_slack_alert(
            message=(
                f"ELT pipeline completed successfully.\n"
                f"Table: {schema}.{table}\n"
                f"Rows processed: {ctas_result.get('row_count', 'N/A')}"
            ),
            status="info"
        )
        
        logger.info("RunELT_Alert flow completed successfully")
        
        return {
            "status": "success",
            "ctas_result": ctas_result,
            "validation_result": validation_result
        }
        
    except Exception as e:
        logger.error(f"Flow execution failed: {str(e)}")
        
        # Send error notification to Slack
        send_slack_alert(
            message=f"ELT pipeline failed with error:\n{str(e)}",
            status="error"
        )
        
        raise


# Deployment scheduling configuration:
# To deploy this flow with @daily cron schedule starting 2025-01-10:
#
# from prefect.deployments import Deployment
# from prefect.server.schemas.schedules import CronSchedule
# from datetime import datetime
#
# deployment = Deployment.build_from_flow(
#     flow=run_elt_alert,
#     name="daily-elt-deployment",
#     schedule=CronSchedule(
#         cron="0 0 * * *",
#         timezone="UTC"
#     ),
#     parameters={},
# )
# deployment.apply()
#
# Note: Catchup/backfill is disabled (catchup=False in Airflow terms)
# Prefect does not have catchup by default - only runs current scheduled times.


if __name__ == "__main__":
    # Local execution entry point
    result = run_elt_alert()
    print(f"Flow execution result: {result}")