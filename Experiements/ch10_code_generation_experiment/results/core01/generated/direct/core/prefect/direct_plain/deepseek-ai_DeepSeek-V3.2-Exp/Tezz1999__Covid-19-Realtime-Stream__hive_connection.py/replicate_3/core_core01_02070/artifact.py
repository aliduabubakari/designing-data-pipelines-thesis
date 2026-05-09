import subprocess
from typing import Any
from prefect import flow, task
from prefect_sqlalchemy import SqlAlchemyConnector
from sqlalchemy import text
import asyncio


@task
def run_after_loop() -> str:
    """
    Execute a shell command to display the current user.
    """
    try:
        result = subprocess.run(
            ["bash", "-c", "echo `whoami`"],
            capture_output=True,
            text=True,
            check=True
        )
        return result.stdout.strip()
    except subprocess.CalledProcessError as e:
        raise RuntimeError(f"Shell command failed: {e.stderr}") from e


@task
def hive_script_task() -> None:
    """
    Execute Hive database operations including database creation,
    table creation, and data insertion.
    """
    # Using SqlAlchemyConnector for Hive connection
    # This assumes a prefect-sqlalchemy block named "hive-local" is configured
    try:
        with SqlAlchemyConnector.load("hive-local") as connector:
            with connector.get_connection(begin=False) as connection:
                # Execute Hive SQL queries
                queries = [
                    "create database if not exists mydb",
                    "CREATE TABLE IF NOT EXISTS mydb.test_af(`test` int)",
                    "insert into mydb.test_af values (2)"
                ]
                
                for query in queries:
                    # Using text() for SQLAlchemy 2.0 compatibility
                    connection.execute(text(query))
                    connection.commit()
                    
    except Exception as e:
        raise RuntimeError(f"Hive operation failed: {e}") from e


@flow
def hive_script() -> None:
    """
    Main flow for Hive database operations.
    Linear workflow: shell command -> Hive operations.
    """
    # Step 1: Execute shell command
    user_result = run_after_loop()
    print(f"Current user: {user_result}")
    
    # Step 2: Execute Hive database operations
    hive_script_task()
    
    print("Pipeline completed successfully")


if __name__ == "__main__":
    # Schedule: cron expression "00 1 * * *" (daily at 1:00 AM)
    # For production deployment, create a deployment with this schedule
    hive_script()