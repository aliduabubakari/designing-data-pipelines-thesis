import os
import requests
import snowflake.connector
from prefect import flow, task


@task(name="run_ctas_mau_summary")
def run_ctas_mau_summary(conn, sql: str) -> bool:
    """Execute CTAS to create or replace analytics.mau_summary."""
    cursor = conn.cursor()
    try:
        cursor.execute(sql)
        conn.commit()
        return True
    except Exception as e:
        conn.rollback()
        raise RuntimeError(f"CTAS execution failed: {e}") from e
    finally:
        cursor.close()


@task(name="validate_mau_summary")
def validate_mau_summary(conn) -> bool:
    """Validate that the target analytics table contains data."""
    cursor = conn.cursor()
    try:
        cursor.execute("SELECT COUNT(*) FROM analytics.mau_summary")
        row_count = cursor.fetchone()[0]
        if row_count == 0:
            raise ValueError("Validation failed: analytics.mau_summary is empty.")
        return True
    except Exception as e:
        raise RuntimeError(f"Data validation failed: {e}") from e
    finally:
        cursor.close()


@task(name="send_slack_alert")
def send_slack_alert(message: str, webhook_url: str) -> None:
    """Send a failure notification to Slack via HTTP request."""
    payload = {"text": message}
    response = requests.post(webhook_url, json=payload)
    response.raise_for_status()


@flow(name="RunELT_Alert")
def run_elt_alert(
    snowflake_conn: dict = None,
    slack_webhook_url: str = None
) -> None:
    """
    Builds ELT tables using SQL CTAS with Snowflake, validates data,
    and sends Slack alerts on failures.

    Scheduling Note: Deploy with Prefect CLI using:
        prefect deployment build run_elt_alert.py:run_elt_alert -n "RunELT_Alert" -q default
    Then schedule with:
        prefect deployment run --schedule "@daily" --start-date 2025-01-10 --no-catchup
    """
    if snowflake_conn is None:
        snowflake_conn = {
            "account": os.getenv("SNOWFLAKE_ACCOUNT", "your_account"),
            "user": os.getenv("SNOWFLAKE_USER", "your_user"),
            "password": os.getenv("SNOWFLAKE_PASSWORD", "your_password"),
            "database": "ANALYTICS",
            "schema": "PUBLIC",
            "warehouse": "COMPUTE_WH",
        }

    if slack_webhook_url is None:
        slack_webhook_url = os.getenv("SLACK_WEBHOOK_URL", "https://hooks.slack.com/services/PLACEHOLDER")

    conn = snowflake.connector.connect(**snowflake_conn)
    sql = (
        "SELECT TO_VARCHAR(A.timestamp, 'YYYY-MM') AS month, "
        "COUNT(DISTINCT B.userid) AS mau "
        "FROM raw_data.session_timestamp A "
        "JOIN raw_data.user_session_channel B ON A.sessionid = B.sessionid "
        "GROUP BY 1;"
    )

    try:
        # Linear execution: CTAS -> Validation
        run_ctas_mau_summary(conn, sql)
        validate_mau_summary(conn)
    except Exception as e:
        # Failure handling: Send Slack alert and re-raise for Prefect state tracking
        send_slack_alert(message=f"Pipeline RunELT_Alert failed: {str(e)}", webhook_url=slack_webhook_url)
        raise
    finally:
        conn.close()


if __name__ == "__main__":
    run_elt_alert()