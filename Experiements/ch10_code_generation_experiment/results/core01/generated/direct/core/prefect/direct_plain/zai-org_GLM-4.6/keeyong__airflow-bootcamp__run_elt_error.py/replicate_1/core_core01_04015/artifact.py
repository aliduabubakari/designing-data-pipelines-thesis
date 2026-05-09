from prefect import flow, task
import snowflake.connector
from typing import Dict, Any


@task
def run_ctas_mau_summary() -> Dict[str, Any]:
    """
    Create or replace analytics table using CTAS with validation.
    Creates monthly active users summary from raw session data.
    """
    # Snowflake connection parameters - in production, use Prefect secrets or env vars
    conn_params = {
        'user': 'your_username',
        'password': 'your_password',
        'account': 'your_account',
        'warehouse': 'your_warehouse',
        'database': 'your_database',
        'schema': 'analytics'
    }
    
    sql_query = """
    CREATE OR REPLACE TABLE analytics.mau_summary AS
    SELECT 
        TO_VARCHAR(A.timestamp, 'YYYY-MM') AS month, 
        COUNT(DISTINCT B.userid) AS mau 
    FROM raw_data.session_timestamp A 
    JOIN raw_data.user_session_channel B ON A.sessionid = B.sessionid 
    GROUP BY 1;
    """
    
    try:
        # Execute CTAS operation
        conn = snowflake.connector.connect(**conn_params)
        cursor = conn.cursor()
        
        # Drop temp table if exists
        cursor.execute("DROP TABLE IF EXISTS analytics.temp_mau_summary")
        
        # Create temp table first for validation
        temp_sql = sql_query.replace("analytics.mau_summary", "analytics.temp_mau_summary")
        cursor.execute(temp_sql)
        
        # Validate temp table has data
        cursor.execute("SELECT COUNT(*) FROM analytics.temp_mau_summary")
        row_count = cursor.fetchone()[0]
        
        if row_count == 0:
            raise ValueError("CTAS operation produced no rows")
        
        # Create final table
        cursor.execute(sql_query)
        
        # Get table info for output
        cursor.execute("SELECT COUNT(*) FROM analytics.mau_summary")
        final_row_count = cursor.fetchone()[0]
        
        cursor.close()
        conn.close()
        
        return {
            "status": "success",
            "table": "analytics.mau_summary",
            "rows_processed": final_row_count,
            "validation_passed": True
        }
        
    except Exception as e:
        return {
            "status": "failed",
            "error": str(e),
            "table": "analytics.mau_summary",
            "validation_passed": False
        }


@flow(name="RunELT_Alert")
def run_elt_alert_flow():
    """
    Builds ELT tables using SQL CTAS with Snowflake, validates data, and sends Slack alerts on failures.
    Processes tables sequentially with data validation and failure alerts.
    """
    # Run the CTAS operation for mau_summary table
    result = run_ctas_mau_summary.submit()
    
    # Get the result
    ctas_result = result.result()
    
    # Check if operation was successful
    if ctas_result["status"] == "failed":
        print(f"CTAS operation failed: {ctas_result['error']}")
        # In a real implementation, you would send a Slack notification here
        raise Exception(f"Pipeline failed: {ctas_result['error']}")
    
    print(f"Successfully created {ctas_result['table']} with {ctas_result['rows_processed']} rows")
    return ctas_result


if __name__ == "__main__":
    # For deployment scheduling, use Prefect deployment with cron schedule: @daily
    # Start date: 2025-01-10, Catchup: False
    run_elt_alert_flow()