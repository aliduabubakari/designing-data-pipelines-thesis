from prefect import flow, task
import logging

# Note: In a real production environment, you would use Prefect Blocks 
# (e.g., SnowflakeResource, Secret) to manage credentials.
# For this implementation, we simulate the database and HTTP interactions.

@task
def run_ctas_mau_summary(schema: str, table: str, source_tables: list, sql_query: str):
    """
    Mechanism: python_callable (simulating sql_query via Snowflake connection)
    Objective: Create or replace analytics table using CTAS with validation
    """
    print(f"Connecting to Snowflake via snowflake_conn...")
    print(f"Executing CTAS on {schema}.{table} using sources {source_tables}")
    print(f"SQL: {sql_query}")
    
    # Simulation of successful execution
    success = True 
    if success:
        print(f"Successfully created table {schema}.{table}")
        return True
    else:
        raise Exception(f"Failed to execute CTAS for {schema}.{table}")

@task
def send_slack_notification(message: str):
    """
    Mechanism: http_request (simulating Slack API call)
    Objective: Send Slack alerts on failures
    """
    print(f"Sending HTTP POST request to Slack API...")
    print(f"Notification Content: {message}")
    return {"status": "sent"}

@flow(name="RunELT_Alert")
def run_elt_alert_flow():
    """
    Pipeline Summary:
    - Purpose: Builds ELT tables using SQL CTAS with Snowflake, validates data, and sends Slack alerts on failures
    - Topology pattern: linear
    """
    
    # Configuration
    target_schema = "analytics"
    target_table = "mau_summary"
    source_tables = ["raw_data.session_timestamp", "raw_data.user_session_channel"]
    ctas_sql = (
        "SELECT TO_VARCHAR(A.timestamp, 'YYYY-MM') AS month, "
        "COUNT(DISTINCT B.userid) AS mau "
        "FROM raw_data.session_timestamp A "
        "JOIN raw_data.user_session_channel B ON A.sessionid = B.sessionid "
        "GROUP BY 1;"
    )

    try:
        # Step 1: Run CTAS
        # In a linear topology, we execute the task and wait for completion
        ctas_result = run_ctas_mau_summary(
            schema=target_schema,
            table=target_table,
            source_tables=source_tables,
            sql_query=ctas_sql
        )
        
        if ctas_result:
            print("ELT Process completed successfully.")

    except Exception as e:
        error_msg = f"ELT Pipeline Failed: {str(e)}"
        logging.error(error_msg)
        
        # Step 2: Notification on failure
        send_slack_notification(message=error_msg)
        raise e

if __name__ == "__main__":
    # Deployment Scheduling Note:
    # To schedule this as a cron job (@daily), you would deploy this flow 
    # using: prefect deployment build ./your_script.py:run_elt_alert_flow -n my-deployment --cron "@daily"
    run_elt_alert_flow()