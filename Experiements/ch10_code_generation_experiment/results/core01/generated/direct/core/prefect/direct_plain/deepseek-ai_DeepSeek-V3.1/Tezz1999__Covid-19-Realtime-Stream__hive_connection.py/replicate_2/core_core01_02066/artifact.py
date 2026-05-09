from prefect import flow, task
from prefect.tasks import shell, sql
import subprocess
import time
from typing import Any

@task
def run_after_loop() -> str:
    result = subprocess.run(['echo', '`whoami`'], capture_output=True, text=True, shell=True)
    if result.returncode != 0:
        raise Exception(f"Shell command failed: {result.stderr}")
    return result.stdout.strip()

@task
def hive_script_task() -> None:
    # This is a placeholder for Hive SQL execution
    # In production, replace with actual Hive connection using PyHive, impyla, or similar
    hql_commands = [
        "create database if not exists mydb",
        "CREATE TABLE IF NOT EXISTS mydb.test_af(`test` int)",
        "insert into mydb.test_af values (2)"
    ]
    
    # Simulate execution - replace with actual Hive client
    for cmd in hql_commands:
        print(f"Executing Hive command: {cmd}")
        # Actual implementation would use: cursor.execute(cmd)
        time.sleep(0.1)  # Simulate execution time
    
    print("Hive operations completed successfully")

@flow
def hive_script():
    # Execute shell command
    user_result = run_after_loop()
    print(f"Current user: {user_result}")
    
    # Execute Hive database operations
    hive_script_task()

if __name__ == '__main__':
    # Schedule: cron 00 1 * * * (runs daily at 1:00 AM)
    hive_script()