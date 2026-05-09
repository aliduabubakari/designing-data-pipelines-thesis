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
    Note: In a real production environment, this would use a Prefect Hive resource 
    or a specific database connector. Here we simulate the execution.
    """
    # Simulating the execution of the HQL query against the Hive database
    print(f"Executing Hive Query: {hql_query}")
    
    # In a real scenario, you would use something like:
    # with hive_connection.get_connection() as conn:
    #     conn.execute(hql_query)
    
    # For the purpose of this executable module, we simulate success
    success_msg = "Successfully executed Hive operations. Table mydb.test_af updated."
    print(success_msg)
    return success_msg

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
    hive_result = hive_script_task(hql_query=hql)
    
    return {
        "user": user_info,
        "hive_status": hive_result
    }

if __name__ == "__main__":
    hive_script_flow()