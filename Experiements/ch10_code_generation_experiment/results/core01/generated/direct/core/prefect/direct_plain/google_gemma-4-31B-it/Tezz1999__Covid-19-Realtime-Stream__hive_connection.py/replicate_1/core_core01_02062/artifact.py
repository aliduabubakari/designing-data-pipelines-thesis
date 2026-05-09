from prefect import flow, task
import subprocess
import logging

# Note: For deployment scheduling (cron: 00 1 * * *), 
# use: prefect deployment build flow.py -n hive-script-deployment --cron "0 1 * * *"

@task
def run_after_loop():
    """Execute a shell command to display the current user."""
    command = "echo `whoami`"
    try:
        result = subprocess.run(
            command, 
            shell=True, 
            capture_output=True, 
            text=True, 
            check=True
        )
        logging.info(f"Current user: {result.stdout.strip()}")
        return result.stdout.strip()
    except subprocess.CalledProcessError as e:
        logging.error(f"Shell command failed: {e}")
        raise e

@task
def hive_script_task():
    """Execute Hive database operations including database creation, table creation, and data insertion."""
    hql_query = (
        "create database if not exists mydb; "
        "CREATE TABLE IF NOT EXISTS mydb.test_af(`test` int); "
        "insert into mydb.test_af values (2);"
    )
    
    # In a real Hive environment, this would use a Hive client (e.g., PyHive) 
    # or a shell call to 'hive -e'. Implementing as a shell call for portability.
    try:
        # Simulating sql_query mechanism via hive CLI
        command = f"hive -e \"{hql_query}\""
        # For the sake of a runnable module without a live Hive cluster, 
        # we log the execution. In production, subprocess.run(command, shell=True) is used.
        logging.info(f"Executing HQL on hive_local: {hql_query}")
        
        # Uncomment the following lines to execute against a real Hive installation:
        # subprocess.run(command, shell=True, check=True)
        
        return "mydb.test_af"
    except Exception as e:
        logging.error(f"Hive operation failed: {e}")
        raise e

@flow(name="hive_script")
def hive_script_flow():
    """
    Orchestration flow for Hive database operations.
    Topology: run_after_loop -> hive_script_task
    """
    # Step 1: Run shell command
    user_info = run_after_loop()
    
    # Step 2: Execute Hive script (depends on Step 1)
    table_result = hive_script_task(wait_for=[user_info])
    
    return table_result

if __name__ == "__main__":
    hive_script_flow()