from prefect import flow, task
import subprocess
import logging

# Note: For production Hive connectivity, use a dedicated library like pyhive 
# or a Prefect Hive block. This implementation uses a shell-based hive -e 
# approach to ensure compatibility with the 'sql_query' mechanism mapping 
# for Hive environments.

@task
def run_after_loop():
    """Execute a shell command to display the current user."""
    command = "echo `whoami`"
    result = subprocess.run(command, shell=True, capture_output=True, text=True)
    logging.info(f"Current User: {result.stdout.strip()}")
    return result.stdout.strip()

@task
def hive_script_task():
    """Execute Hive database operations including database creation, table creation, and data insertion."""
    hql_query = (
        "create database if not exists mydb; "
        "CREATE TABLE IF NOT EXISTS mydb.test_af(`test` int); "
        "insert into mydb.test_af values (2);"
    )
    
    # Mechanism: sql_query mapped to hive shell execution for hive_local
    # In a real environment, this would use a connection object.
    cmd = f"hive -e \"{hql_query}\""
    result = subprocess.run(cmd, shell=True, capture_output=True, text=True)
    
    if result.returncode != 0:
        raise RuntimeError(f"Hive query failed: {result.stderr}")
    
    logging.info("Hive operations completed successfully. Table mydb.test_af updated.")
    return "mydb.test_af"

@flow(name="hive_script")
def hive_script_flow():
    """
    Orchestration flow for Hive database operations.
    Topology: Linear (run_after_loop -> hive_script_task)
    """
    # Step 1: Run shell command
    user = run_after_loop()
    
    # Step 2: Execute Hive SQL (Dependent on Step 1)
    table_name = hive_script_task()
    
    return table_name

if __name__ == "__main__":
    # Deployment Scheduling Note: 
    # To schedule this flow with cron '00 1 * * *', use:
    # prefect deployment build hive_script_flow.py -n hive-script-deploy --cron "0 1 * * *"
    hive_script_flow()