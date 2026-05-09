from prefect import flow, task
from prefect.tasks import shell
import subprocess
import sys
from typing import Any

@task
def run_after_loop() -> str:
    """Execute shell command to display current user"""
    try:
        result = subprocess.run(
            ["echo", "$(whoami)"],
            shell=True,
            capture_output=True,
            text=True,
            check=True
        )
        print(f"Current user: {result.stdout.strip()}")
        return result.stdout.strip()
    except subprocess.CalledProcessError as e:
        print(f"Shell command failed: {e}")
        raise

@task
def hive_script_task() -> None:
    """Execute Hive database operations"""
    try:
        # Using beeline to execute Hive queries
        hive_query = """
        create database if not exists mydb;
        CREATE TABLE IF NOT EXISTS mydb.test_af(`test` int);
        insert into mydb.test_af values (2);
        """
        
        # Assuming beeline is available and configured
        result = subprocess.run(
            ["beeline", "-u", "jdbc:hive2://localhost:10000", "-e", hive_query],
            capture_output=True,
            text=True,
            check=True
        )
        print("Hive operations completed successfully")
        print(result.stdout)
    except subprocess.CalledProcessError as e:
        print(f"Hive query execution failed: {e}")
        print(f"Error output: {e.stderr}")
        raise

@flow(name="hive_script")
def hive_script_flow():
    """Execute Hive database operations workflow"""
    # Step 1: Run shell command
    user_result = run_after_loop()
    
    # Step 2: Execute Hive operations (depends on step 1)
    hive_script_task()

if __name__ == "__main__":
    # Schedule: cron 00 1 * * * (runs daily at 1:00 AM)
    hive_script_flow()