import subprocess
from prefect import flow, task

@task
def run_after_loop(bash_command: str) -> str:
    """
    Execute a shell command to display the current user.
    """
    try:
        result = subprocess.check_output(bash_command, shell=True, text=True)
        print(f"Shell command output: {result.strip()}")
        return result.strip()
    except subprocess.CalledProcessError as e:
        print(f"Error executing shell command: {e}")
        raise

@task
def hive_script_task(hql_query: str) -> str:
    """
    Execute Hive database operations including database creation, table creation, and data insertion.
    Note: In a real production environment, this would use a Hive connection resource.
    For this implementation, we simulate the SQL execution logic.
    """
    # In a real scenario, one would use a library like pyhive or impala.dbapi
    # to connect to the 'hive_local' database.
    print(f"Executing Hive Query: {hql_query}")
    
    # Simulating successful execution
    print("Hive operations completed successfully.")
    return "mydb.test_af"

@flow(name="hive_script")
def hive_script_flow():
    """
    Orchestrates the Hive database operations pipeline.
    
    Deployment Scheduling Note:
    To run this on a cron schedule (00 1 * * *), deploy this flow using:
    prefect deployment build ./hive_script.py:hive_script_flow -n hive-deployment --cron "0 1 * * *"
    """
    
    # Step 1: run_after_loop
    user_info = run_after_loop(bash_command="echo `whoami`")
    
    # Step 2: hive_script_task (Depends on run_after_loop)
    hql = "create database if not exists mydb; CREATE TABLE IF NOT EXISTS mydb.test_af(`test` int); insert into mydb.test_af values (2);"
    table_name = hive_script_task(hql_query=hql)
    
    print(f"Pipeline finished. Target table: {table_name}")

if __name__ == "__main__":
    hive_script_flow()