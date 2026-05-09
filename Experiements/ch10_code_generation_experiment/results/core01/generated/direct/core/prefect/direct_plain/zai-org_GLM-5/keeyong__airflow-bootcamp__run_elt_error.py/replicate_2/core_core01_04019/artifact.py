"""
Prefect 2.x Flow: RunELT_Alert
Purpose: Builds ELT tables using SQL CTAS with Snowflake, validates data, and sends Slack alerts on failures
Pipeline ID: keeyong__airflow-bootcamp__run_elt_error.py
"""

from prefect import flow, task, get_run_logger
from typing import Optional, Dict, Any
import os

# Configuration - use environment variables with safe defaults
SNOWFLAKE_ACCOUNT = os.getenv("SNOWFLAKE_ACCOUNT", "account")
SNOWFLAKE_USER = os.getenv("SNOWFLAKE_USER", "user")
SNOWFLAKE_PASSWORD = os.getenv("SNOWFLAKE_PASSWORD", "password")
SNOWFLAKE_DATABASE = os.getenv("SNOWFLAKE_DATABASE", "analytics")
SNOWFLAKE_SCHEMA = os.getenv("SNOWFLAKE_SCHEMA", "analytics")
SNOWFLAKE_WAREHOUSE = os.getenv("SNOWFLAKE_WAREHOUSE", "compute_wh")
SNOWFLAKE_ROLE = os.getenv("SNOWFLAKE_ROLE", "role")

SLACK_WEBHOOK_URL = os.getenv("SLACK_WEBHOOK_URL", "")


def get_snowflake_connection():
    """Create and return a Snowflake database connection."""
    import snowflake.connector
    
    return snowflake.connector.connect(
        account=SNOWFLAKE_ACCOUNT,
        user=SNOWFLAKE_USER,
        password=SNOWFLAKE_PASSWORD,
        database=SNOWFLAKE_DATABASE,
        schema=SNOWFLAKE_SCHEMA,
        warehouse=SNOWFLAKE_WAREHOUSE,
        role=SNOWFLAKE_ROLE
    )


@task(name="run_ctas_mau_summary", retries=2, retry_delay_seconds=60)
def run_ctas_mau_summary(
    schema: str = "analytics",
    table: str = "mau_summary"
) -> Dict[str, Any]:
    """
    Create or replace analytics table using CTAS with validation.
    
    Mechanism: sql_query - Execute SQL against Snowflake database connection.
    
    Args:
        schema: Target schema name (default: analytics)
        table: Target table name (default: mau_summary)
        
    Returns:
        dict with execution results including table name and row count
    """
    logger = get_run_logger()
    
    sql_query = """
        SELECT 
            TO_VARCHAR(A.timestamp, 'YYYY-MM') AS month, 
            COUNT(DISTINCT B.userid) AS mau 
        FROM raw_data.session_timestamp A 
        JOIN raw_data.user_session_channel B 
            ON A.sessionid = B.sessionid 
        GROUP BY 1
    """
    
    full_table_name = f"{schema}.{table}"
    ctas_sql = f"CREATE OR REPLACE TABLE {full_table_name} AS {sql_query}"
    
    logger.info(f"Executing CTAS for table: {full_table_name}")
    
    conn = None
    cursor = None
    
    try:
        conn = get_snowflake_connection()
        cursor = conn.cursor()
        
        # Execute CTAS
        cursor.execute(ctas_sql)
        logger.info(f"CTAS statement executed for {full_table_name}")
        
        # Get row count for validation
        cursor.execute(f"SELECT COUNT(*) FROM {full_table_name}")
        row_count = cursor.fetchone()[0]
        
        logger.info(f"CTAS completed successfully. Rows inserted: {row_count}")
        
        return {
            "status": "success",
            "table": full_table_name,
            "row_count": row_count
        }
        
    except Exception as e:
        logger.error(f"CTAS failed for {full_table_name}: {str(e)}")
        raise
    finally:
        if cursor:
            cursor.close()
        if conn:
            conn.close()


@task(name="validate_mau_summary_data")
def validate_mau_summary_data(ctas_result: Dict[str, Any]) -> Dict[str, Any]:
    """
    Validate the data in the created MAU summary table.
    
    Args:
        ctas_result: Result from CTAS operation containing table info
        
    Returns:
        dict with validation results
    """
    logger = get_run_logger()
    
    table_name = ctas_result["table"]
    row_count = ctas_result["row_count"]
    
    logger.info(f"Validating data in table: {table_name}")
    
    validation_passed = True
    validation_messages = []
    
    # Validation Check 1: Row count must be greater than 0
    if row_count == 0:
        validation_passed = False
        validation_messages.append("Validation failed: Row count is 0")
    
    conn = None
    cursor = None
    
    try:
        conn = get_snowflake_connection()
        cursor = conn.cursor()
        
        # Validation Check 2: No NULL months
        cursor.execute(f"SELECT COUNT(*) FROM {table_name} WHERE month IS NULL")
        null_month_count = cursor.fetchone()[0]
        if null_month_count > 0:
            validation_messages.append(f"Warning: Found {null_month_count} rows with NULL month values")
        
        # Validation Check 3: Verify expected columns exist
        cursor.execute(f"DESCRIBE TABLE {table_name}")
        columns = [row[0].upper() for row in cursor.fetchall()]
        
        expected_columns = ["MONTH", "MAU"]
        for col in expected_columns:
            if col not in columns:
                validation_passed = False
                validation_messages.append(f"Validation failed: Missing expected column '{col}'")
        
        # Validation Check 4: Verify MAU values are positive
        cursor.execute(f"SELECT COUNT(*) FROM {table_name} WHERE mau <= 0")
        invalid_mau_count = cursor.fetchone()[0]
        if invalid_mau_count > 0:
            validation_messages.append(f"Warning: Found {invalid_mau_count} rows with invalid MAU values")
        
        result = {
            "validation_passed": validation_passed,
            "table": table_name,
            "row_count": row_count,
            "messages": validation_messages
        }
        
        if validation_passed:
            logger.info(f"Validation passed for {table_name}")
        else:
            logger.warning(f"Validation failed for {table_name}: {validation_messages}")
        
        return result
        
    except Exception as e:
        logger.error(f"Validation query failed: {str(e)}")
        return {
            "validation_passed": False,
            "table": table_name,
            "row_count": row_count,
            "messages": [f"Validation error: {str(e)}"]
        }
    finally:
        if cursor:
            cursor.close()
        if conn:
            conn.close()


@task(name="send_slack_alert")
def send_slack_alert(
    validation_result: Dict[str, Any],
    pipeline_status: str = "success"
) -> Dict[str, Any]:
    """
    Send Slack notification about the pipeline execution status.
    
    Mechanism: http_request - Perform HTTP request to Slack webhook API.
    
    Args:
        validation_result: Result from validation step
        pipeline_status: Overall pipeline status (success/failed)
        
    Returns:
        dict with notification status
    """
    import requests
    import json
    
    logger = get_run_logger()
    
    if not SLACK_WEBHOOK_URL:
        logger.warning("Slack webhook URL not configured, skipping notification")
        return {"status": "skipped", "reason": "no_webhook_url"}
    
    table_name = validation_result.get("table", "unknown")
    row_count = validation_result.get("row_count", 0)
    messages = validation_result.get("messages", [])
    
    if pipeline_status == "success":
        color = "good"
        status_emoji = ":white_check_mark:"
        status_text = "SUCCESS"
    else:
        color = "danger"
        status_emoji = ":x:"
        status_text = "FAILED"
    
    payload = {
        "attachments": [
            {
                "color": color,
                "title": f"{status_emoji} ELT Pipeline {status_text}",
                "fields": [
                    {"title": "Pipeline", "value": "RunELT_Alert", "short": True},
                    {"title": "Status", "value": status_text, "short": True},
                    {"title": "Table", "value": table_name, "short": True},
                    {"title": "Row Count", "value": str(row_count), "short": True}
                ],
                "footer": "Prefect 2.x Flow"
            }
        ]
    }
    
    if messages:
        payload["attachments"][0]["fields"].append({
            "title": "Details",
            "value": "\n".join(messages),
            "short": False
        })
    
    try:
        response = requests.post(
            SLACK_WEBHOOK_URL,
            data=json.dumps(payload),
            headers={"Content-Type": "application/json"},
            timeout=30
        )
        
        if response.status_code == 200:
            logger.info("Slack notification sent successfully")
            return {"status": "sent", "response_code": response.status_code}
        else:
            logger.error(f"Slack notification failed with status {response.status_code}: {response.text}")
            return {"status": "failed", "error": response.text}
            
    except Exception as e:
        logger.error(f"Error sending Slack notification: {str(e)}")
        return {"status": "error", "error": str(e)}


@flow(
    name="RunELT_Alert",
    description="Builds ELT tables using SQL CTAS with Snowflake, validates data, and sends Slack alerts on failures"
)
def run_elt_alert_flow(
    schema: str = "analytics",
    table: str = "mau_summary"
) -> Dict[str, Any]:
    """
    Main flow for ELT pipeline with CTAS, validation, and alerting.
    
    Processes tables sequentially with data validation and failure alerts.
    
    Args:
        schema: Target schema name (default: analytics)
        table: Target table name (default: mau_summary)
        
    Returns:
        dict with final pipeline status
    """
    logger = get_run_logger()
    
    logger.info("Starting RunELT_Alert pipeline")
    logger.info(f"Target table: {schema}.{table}")
    
    try:
        # Step 1: Run CTAS to create/replace the analytics table
        ctas_result = run_ctas_mau_summary(schema=schema, table=table)
        
        # Step 2: Validate the data in the created table
        validation_result = validate_mau_summary_data(ctas_result)
        
        # Step 3: Send notification based on validation results
        if validation_result["validation_passed"]:
            send_slack_alert(validation_result, pipeline_status="success")
            logger.info("Pipeline completed successfully")
            return {
                "status": "success",
                "table": ctas_result["table"],
                "row_count": ctas_result["row_count"],
                "validation_passed": True
            }
        else:
            # Validation failed - send failure alert
            send_slack_alert(validation_result, pipeline_status="failed")
            logger.error(f"Pipeline validation failed: {validation_result['messages']}")
            return {
                "status": "validation_failed",
                "table": ctas_result["table"],
                "row_count": ctas_result["row_count"],
                "validation_passed": False,
                "messages": validation_result["messages"]
            }
            
    except Exception as e:
        logger.error(f"Pipeline execution failed: {str(e)}")
        
        # Send failure notification
        error_result = {
            "table": f"{schema}.{table}",
            "row_count": 0,
            "messages": [f"Execution error: {str(e)}"]
        }
        send_slack_alert(error_result, pipeline_status="failed")
        
        raise


if __name__ == "__main__":
    # Deployment scheduling configuration:
    # To deploy with daily schedule, run:
    #   prefect deployment build run_elt_alert:run_elt_alert_flow \
    #       --name "daily-elt-alert" \
    #       --cron "0 0 * * *" \
    #       --timezone "UTC"
    #   prefect deployment apply run_elt_alert_flow-deployment.yaml
    #
    # Schedule: @daily (cron: 0 0 * * *)
    # Start date: 2025-01-10
    # Catchup/backfill: False
    
    run_elt_alert_flow()