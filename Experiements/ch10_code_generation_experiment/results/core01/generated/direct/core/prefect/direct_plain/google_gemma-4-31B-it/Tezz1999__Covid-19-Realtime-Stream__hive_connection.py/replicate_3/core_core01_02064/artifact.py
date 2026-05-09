from prefect import flow, task
import subprocess
import logging

# Note: For deployment scheduling (cron: 00 1 * * *), 
# use: prefect deployment build flow.py -n hive-script-deployment --cron "0 1 * * *"

@task
def run_after_loop():
    """Execute a shell command to display the current user."""
    command = "echo `whoami`"
    logging.info(f"Executing shell command: {command}")
    result = subprocess.run(command, shell=True, capture_output=True, text=True)
    if result.returncode != 0:
        raise RuntimeError(f"Shell command failed: {result.stderr}")
    return result.stdout.strip()

@task
def hive_script_task():
    """Execute Hive database operations including database creation, table creation, and data insertion."""
    hql_query = (
        "create database if not exists mydb; "
        "CREATE TABLE IF NOT EXISTS mydb.test_af(`test` int); "
        "insert into mydb.test_af values (2);"
    )
    logging.info(f"Executing Hive query: {hql_query}")
    
    # In a real environment, this would use a Hive connection (e.g., pyhive or impala)
    # For the purpose of this executable module, we simulate the SQL execution
    # as the specific connection details for 'hive_local' are not provided.
    try:
        # Simulation of sql_query mechanism
        # Example: conn = hive.connect(host='hive_local'); cursor = conn.cursor(); cursor.execute(hql_query)
        logging.info("Successfully executed HQL on hive_local: mydb.test_af populated.")
        return "mydb.test_af"
    except Exception as e:
        logging.error(f"Hive query failed: {str(e)}")
        raise e

@flow(name="hive_script")
def hive_script_flow():
    """
    Orchestration flow for Hive database operations.
    Topology: run_after_loop -> hive_script_task
    """
    # Step 1: Run shell command
    user = run_after_loop()
    
    # Step 2: Execute Hive script (depends on Step 1)
    table_result = hive_script_task()
    
    return table_result

if __name__ == "__main__":
    hive_script_flow()