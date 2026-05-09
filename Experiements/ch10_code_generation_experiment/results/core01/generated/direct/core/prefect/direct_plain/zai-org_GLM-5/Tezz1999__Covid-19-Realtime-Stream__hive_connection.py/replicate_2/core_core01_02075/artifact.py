from prefect import flow, task
import subprocess


@task
def run_after_loop():
    """Execute a shell command to display the current user."""
    bash_command = "echo `whoami`"
    result = subprocess.run(
        bash_command,
        shell=True,
        capture_output=True,
        text=True
    )
    if result.returncode != 0:
        raise Exception(f"Shell command failed: {result.stderr}")
    print(f"Current user: {result.stdout.strip()}")
    return result.stdout.strip()


@task
def hive_script_task():
    """Execute Hive database operations including database creation, table creation, and data insertion."""
    hql_query = """
create database if not exists mydb;
CREATE TABLE IF NOT EXISTS mydb.test_af(`test` int);
insert into mydb.test_af values (2);
"""
    
    # Execute Hive query using Hive CLI
    # Assumes hive command is available in the environment
    result = subprocess.run(
        ["hive", "-e", hql_query],
        capture_output=True,
        text=True
    )
    
    if result.returncode != 0:
        raise Exception(f"Hive query failed: {result.stderr}")
    
    print(f"Hive operations completed. Output: {result.stdout}")
    return "mydb.test_af"


@flow(name="hive_script")
def hive_script_flow():
    """Execute Hive database operations including database creation, table creation, and data insertion.
    
    Linear workflow:
    1. Display current user via shell command
    2. Execute Hive database operations (create database, create table, insert data)
    """
    # Step 1: Run shell command to display current user
    user_result = run_after_loop()
    
    # Step 2: Execute Hive database operations (depends on step 1)
    table_result = hive_script_task(wait_for=[user_result])
    
    return table_result


if __name__ == '__main__':
    hive_script_flow()

# Deployment scheduling:
# To deploy with cron schedule (daily at 1:00 AM):
# prefect deployment build hive_script:hive_script_flow --cron "00 1 * * *" --apply
# Or use: prefect deployment run with schedule configuration in prefect.yaml