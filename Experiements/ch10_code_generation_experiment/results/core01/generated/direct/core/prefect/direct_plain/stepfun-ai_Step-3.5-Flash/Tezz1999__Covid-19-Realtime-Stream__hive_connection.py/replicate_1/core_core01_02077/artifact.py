from prefect import flow, task
import subprocess
from pyhive import hive
from typing import Optional

@task(name="run_after_loop")
def run_after_loop(bash_command: str) -> str:
    """Execute a shell command to display the current user."""
    result = subprocess.run(bash_command, shell=True, capture_output=True, text=True)
    if result.returncode != 0:
        raise Exception(f"Shell command failed: {result.stderr}")
    return result.stdout.strip()

@task(name="hive_script_task")
def hive_script_task(hql_query: str) -> None:
    """Execute Hive database operations including database creation, table creation, and data insertion."""
    # Connect to Hive (assuming local default: host='localhost', port=10000)
    conn = None
    try:
        conn = hive.Connection(host='localhost', port=10000)
        cursor = conn.cursor()
        # Split multi-statement query and execute each
        statements = [s.strip() for s in hql_query.split(';') if s.strip()]
        for stmt in statements:
            cursor.execute(stmt)
    except Exception as e:
        raise Exception(f"Hive query failed: {e}")
    finally:
        if conn:
            conn.close()

@flow(name="hive_script")
def hive_script_flow():
    """
    Linear workflow: shell command followed by Hive database operations.
    Schedule: This flow is intended to be deployed with a daily cron schedule at 1 AM (00 1 * * *).
    """
    # Step 1: Execute shell command
    user_output = run_after_loop(bash_command="echo `whoami`")
    
    # Step 2: Execute Hive operations (depends on step 1)
    hive_script_task(
        hql_query="create database if not exists mydb; CREATE TABLE IF NOT EXISTS mydb.test_af(`test` int); insert into mydb.test_af values (2);",
        wait_for=[user_output]
    )

if __name__ == '__main__':
    hive_script_flow()