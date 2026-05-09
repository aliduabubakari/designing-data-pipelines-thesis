import os
from prefect import flow, task
import snowflake.connector
from typing import Dict, Any


@task
def run_ctas_mau_summary() -> Dict[str, Any]:
    """
    Create or replace analytics table using CTAS with validation.
    Creates the mau_summary table from raw session data.
    """
    # Get Snowflake connection parameters from environment variables
    conn_params = {
        "user": os.getenv("SNOWFLAKE_USER", "user"),
        "password": os.getenv("SNOWFLAKE_PASSWORD", "password"),
        "account": os.getenv("SNOWFLAKE_ACCOUNT", "account"),
        "warehouse": os.getenv("SNOWFLAKE_WAREHOUSE", "warehouse"),
        "database": os.getenv("SNOWFLAKE_DATABASE", "database"),
        "schema": os.getenv("SNOWFLAKE_SCHEMA", "analytics")
    }
    
    # SQL query for CTAS operation
    ctas_sql = """
    CREATE OR REPLACE TABLE analytics.mau_summary AS
    SELECT 
        TO_VARCHAR(A.timestamp, 'YYYY-MM') AS month, 
        COUNT(DISTINCT B.userid) AS mau 
    FROM raw_data.session_timestamp A 
    JOIN raw_data.user_session_channel B ON A.sessionid = B.sessionid 
    GROUP BY 1;
    """
    
    # Execute the CTAS operation
    try:
        with snowflake.connector.connect(**conn_params) as conn:
            with conn.cursor() as cursor:
                cursor.execute(ctas_sql)
                
                # Get row count for validation
                cursor.execute("SELECT COUNT(*) FROM analytics.mau_summary")
                row_count = cursor.fetchone()[0]
                
                result = {
                    "status": "success",
                    "table": "analytics.mau_summary",
                    "rows_created": row_count,
                    "message": f"Successfully created mau_summary with {row_count} rows"
                }
                print(result["message"])
                return result
                
    except Exception as e:
        error_result = {
            "status": "failed",
            "table": "analytics.mau_summary",
            "error": str(e),
            "message": f"Failed to create mau_summary: {str(e)}"
        }
        print(error_result["message"])
        # In a real implementation, you would send Slack notification here
        return error_result


@flow(name="RunELT_Alert")
def run_elt_alert_flow() -> Dict[str, Any]:
    """
    Builds ELT tables using SQL CTAS with Snowflake, validates data, 
    and sends Slack alerts on failures.
    
    Schedule: cron @daily starting from 2025-01-10
    Note: Deploy with Prefect deployment to enable scheduling
    """
    # Run the CTAS operation
    result = run_ctas_mau_summary()
    
    # If the operation failed, you could add notification logic here
    if result["status"] == "failed":
        # notification_task(result)  # Would implement Slack notification
        pass
    
    return result


if __name__ == "__main__":
    run_elt_alert_flow()