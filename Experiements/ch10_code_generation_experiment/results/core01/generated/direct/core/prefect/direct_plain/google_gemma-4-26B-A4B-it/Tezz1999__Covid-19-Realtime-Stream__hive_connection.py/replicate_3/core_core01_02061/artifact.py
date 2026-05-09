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
    Note: In a real production environment, this would use a Hive connection resource or a specific driver.
    For this implementation, we simulate the execution of the HQL query.
    """
    # In a real scenario, one might use:
    # from pyhive import hive
    # conn = hive.Connection(host='hive_local', port=10000)
    # cursor = conn.cursor()
    # cursor.execute(hql_query)
    
    print(f"Executing Hive Query: {hql_query}")
    # Simulating successful execution
    return "Successfully executed Hive operations on mydb.test_af"

@flow(name="hive_script")
def hive_script_flow():
    """
    Orchestrates the Hive database operations pipeline.
    
    Deployment Scheduling Note:
    To run this on a cron schedule (00 1 * * *), deploy this flow using:
    prefect deployment build hive_script_flow.py:hive_script_flow -n hive-deployment --cron "0 1 * * *"
    """
    
    # Step 1: run_after_loop
    user_info = run_after_loop(bash_command="echo `whoami`")
    
    # Step 2: hive_script_task (Depends on run_after_loop)
    hql = "create database if not exists mydb; CREATE TABLE IF NOT EXISTS mydb.test_af(`test` int); insert into mydb.test_af values (2);"
    hive_result = hive_script_task(hql_query=hql)
    
    print(f"Pipeline completed. User: {user_info}, Hive Status: {hive_result}")

if __name__ == "__main__":
    hive_script_flow()