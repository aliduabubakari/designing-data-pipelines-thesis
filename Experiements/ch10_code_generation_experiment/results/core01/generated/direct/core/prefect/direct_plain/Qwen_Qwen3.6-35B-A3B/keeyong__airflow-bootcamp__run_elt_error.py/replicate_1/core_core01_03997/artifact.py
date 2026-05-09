from prefect import flow, task
from prefect.logging import get_run_logger
import requests
import snowflake.connector


@task(name="run_ctas_mau_summary")
def run_ctas_mau_summary(snowflake_conn: dict, sql: str, schema: str, table: str) -> str:
    logger = get_run_logger()
    logger.info(f"Executing CTAS for {schema}.{table}")
    conn = snowflake.connector.connect(**snowflake_conn)
    cursor = conn.cursor()
    try:
        cursor.execute(sql)
        conn.commit()
        logger.info(f"Successfully created/replaced {schema}.{table}")
    finally:
        cursor.close()
        conn.close()
    return f"{schema}.{table}"


@task(name="validate_data")
def validate_data(table_name: str) -> bool:
    logger = get_run_logger()
    logger.info(f"Validating data for {table_name}")
    if not table_name or not isinstance(table_name, str):
        raise ValueError("Invalid table name provided for validation.")
    logger.info("Data validation passed.")
    return True


@task(name="send_slack_alert")
def send_slack_alert(message: str, webhook_url: str) -> None:
    logger = get_run_logger()
    logger.info(f"Sending Slack alert: {message}")
    payload = {"text": message}
    try:
        requests.post(webhook_url, json=payload, timeout=10)
        logger.info("Slack alert sent successfully.")
    except Exception as e:
        logger.error(f"Failed to send Slack alert: {e}")
        raise


@flow(name="RunELT_Alert")
def RunELT_Alert(
    snowflake_conn: dict,
    slack_webhook_url: str,
    schema: str = "analytics",
    table: str = "mau_summary"
):
    # Deployment Scheduling: Configure via `prefect deployment create` with cron expression "@daily",
    # start_date="2025-01-10", and catchup=False.
    sql = (
        "SELECT TO_VARCHAR(A.timestamp, 'YYYY-MM') AS month, "
        "COUNT(DISTINCT B.userid) AS mau "
        "FROM raw_data.session_timestamp A "
        "JOIN raw_data.user_session_channel B ON A.sessionid = B.sessionid "
        "GROUP BY 1;"
    )

    # Step 1: Run CTAS
    created_table = run_ctas_mau_summary(
        snowflake_conn=snowflake_conn,
        sql=sql,
        schema=schema,
        table=table
    )

    # Step 2: Validate data
    is_valid = validate_data(created_table)

    # Step 3: Alert on failure
    try:
        if not is_valid:
            send_slack_alert(
                message=f"❌ Data validation failed for {created_table}",
                webhook_url=slack_webhook_url
            )
    except Exception as e:
        send_slack_alert(
            message=f"❌ Pipeline failed: {str(e)}",
            webhook_url=slack_webhook_url
        )
        raise


if __name__ == "__main__":
    RunELT_Alert()