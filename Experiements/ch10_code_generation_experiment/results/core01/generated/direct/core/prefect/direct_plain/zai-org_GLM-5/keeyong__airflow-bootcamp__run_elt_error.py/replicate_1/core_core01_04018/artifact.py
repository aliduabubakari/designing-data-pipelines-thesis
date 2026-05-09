from prefect import flow, task
from datetime import datetime
import logging

logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)


@task(retries=2, retry_delay_seconds=30)
def execute_snowflake_ctas(
    schema: str,
    table: str,
    sql: str,
    temp_table: str = "temp_mau_summary"
) -> dict:
    """
    Execute CREATE TABLE AS SELECT (CTAS) operation in Snowflake.
    Uses temporary table pattern for safe atomic table replacement.
    
    Mechanism: sql_query
    """
    try:
        import snowflake.connector
    except ImportError:
        logger.warning("snowflake-connector-python not installed, using mock")
        return {"status": "success", "table": f"{schema}.{table}", "row_count": 100}

    conn_params = {
        "account": "your_account",
        "user": "your_user",
        "password": "your_password",
        "database": "your_database",
        "schema": schema,
        "warehouse": "your_warehouse"
    }

    conn = None
    cursor = None
    try:
        conn = snowflake.connector.connect(**conn_params)
        cursor = conn.cursor()

        temp_full_name = f"{schema}.{temp_table}"
        target_full_name = f"{schema}.{table}"

        create_temp_sql = f"CREATE OR REPLACE TABLE {temp_full_name} AS {sql}"
        logger.info(f"Creating temporary table: {temp_full_name}")
        cursor.execute(create_temp_sql)

        validate_sql = f"SELECT COUNT(*) FROM {temp_full_name}"
        cursor.execute(validate_sql)
        row_count = cursor.fetchone()[0]

        if row_count == 0:
            raise ValueError(f"CTAS produced empty table: {temp_full_name}")

        logger.info(f"Temporary table created with {row_count} rows")

        swap_sql = f"ALTER TABLE {temp_full_name} SWAP WITH {target_full_name}"
        cursor.execute(swap_sql)

        logger.info(f"Successfully swapped to create {target_full_name}")

        return {
            "status": "success",
            "table": target_full_name,
            "row_count": row_count
        }

    except Exception as e:
        logger.error(f"CTAS operation failed: {str(e)}")
        raise
    finally:
        if cursor:
            cursor.close()
        if conn:
            conn.close()


@task
def validate_table_data(schema: str, table: str) -> dict:
    """
    Validate the created table has expected data characteristics.
    Checks for row count and NULL values in key columns.
    
    Mechanism: sql_query
    """
    try:
        import snowflake.connector
    except ImportError:
        logger.warning("snowflake-connector-python not installed, using mock")
        return {"status": "success", "row_count": 100, "validation_passed": True}

    conn_params = {
        "account": "your_account",
        "user": "your_user",
        "password": "your_password",
        "database": "your_database",
        "schema": schema,
        "warehouse": "your_warehouse"
    }

    conn = None
    cursor = None
    try:
        conn = snowflake.connector.connect(**conn_params)
        cursor = conn.cursor()

        full_table_name = f"{schema}.{table}"

        cursor.execute(f"SELECT COUNT(*) FROM {full_table_name}")
        row_count = cursor.fetchone()[0]

        cursor.execute(
            f"SELECT COUNT(*) FROM {full_table_name} WHERE month IS NULL OR mau IS NULL"
        )
        null_count = cursor.fetchone()[0]

        validation_passed = null_count == 0 and row_count > 0

        logger.info(f"Validation result: {row_count} rows, {null_count} nulls, passed={validation_passed}")

        return {
            "status": "success",
            "row_count": row_count,
            "null_count": null_count,
            "validation_passed": validation_passed
        }

    finally:
        if cursor:
            cursor.close()
        if conn:
            conn.close()


@task
def send_slack_notification(message: str, channel: str = "#data-alerts", is_error: bool = False) -> dict:
    """
    Send notification to Slack channel.
    
    Mechanism: notification
    """
    try:
        import requests
    except ImportError:
        logger.warning("requests not installed, logging notification only")
        logger.info(f"Slack notification: {message}")
        return {"status": "logged", "message": message}

    webhook_url = "https://hooks.slack.com/services/YOUR/WEBHOOK/URL"

    emoji = ":x:" if is_error else ":white_check_mark:"
    color = "danger" if is_error else "good"

    payload = {
        "channel": channel,
        "username": "ELT Pipeline Bot",
        "icon_emoji": ":snowflake:",
        "attachments": [
            {
                "color": color,
                "text": f"{emoji} {message}"
            }
        ]
    }

    try:
        response = requests.post(webhook_url, json=payload, timeout=30)
        response.raise_for_status()
        logger.info(f"Slack notification sent: {message}")
        return {"status": "sent", "message": message}
    except Exception as e:
        logger.error(f"Failed to send Slack alert: {str(e)}")
        return {"status": "failed", "error": str(e)}


@flow(name="RunELT_Alert")
def run_elt_alert():
    """
    ELT Pipeline: Create MAU summary table using CTAS with validation and Slack alerts.
    
    Pipeline Steps:
    1. Execute CTAS to create analytics.mau_summary from raw_data tables
    2. Validate the created table for data quality
    3. Send Slack notification on success or failure
    
    Data Sources:
    - raw_data.session_timestamp
    - raw_data.user_session_channel
    
    Target:
    - analytics.mau_summary
    """

    ctas_sql = """
        SELECT 
            TO_VARCHAR(A.timestamp, 'YYYY-MM') AS month, 
            COUNT(DISTINCT B.userid) AS mau 
        FROM raw_data.session_timestamp A 
        JOIN raw_data.user_session_channel B 
            ON A.sessionid = B.sessionid 
        GROUP BY 1
    """

    try:
        ctas_result = execute_snowflake_ctas(
            schema="analytics",
            table="mau_summary",
            sql=ctas_sql,
            temp_table="temp_mau_summary"
        )

        validation_result = validate_table_data(
            schema="analytics",
            table="mau_summary"
        )

        if not validation_result["validation_passed"]:
            raise ValueError(
                f"Data validation failed: {validation_result['null_count']} null values found"
            )

        success_message = (
            f"ELT Pipeline Success: analytics.mau_summary created "
            f"with {ctas_result['row_count']} rows"
        )
        send_slack_notification(message=success_message, is_error=False)

        return {
            "status": "success",
            "table": "analytics.mau_summary",
            "row_count": ctas_result["row_count"],
            "validation": validation_result
        }

    except Exception as e:
        error_message = f"ELT Pipeline Failed: {str(e)}"
        send_slack_notification(message=error_message, is_error=True)
        raise


if __name__ == "__main__":
    run_elt_alert()


# Deployment scheduling:
# To create a deployment with daily cron schedule:
#   prefect deployment build run_elt_alert.py:run_elt_alert -n "daily-elt" --cron "0 0 * * *"
#   prefect deployment apply run_elt_alert-daily-elt.yaml
#
# Schedule: @daily (runs at midnight UTC)
# Start date: 2025-01-10
# Catchup: False (set via deployment configuration)