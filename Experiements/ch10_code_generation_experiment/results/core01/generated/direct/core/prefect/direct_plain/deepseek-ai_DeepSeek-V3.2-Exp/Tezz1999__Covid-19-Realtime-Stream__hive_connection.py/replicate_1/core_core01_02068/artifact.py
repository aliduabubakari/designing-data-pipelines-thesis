import subprocess
from typing import Any
from prefect import flow, task
from prefect_sqlalchemy import SqlAlchemyConnector
from sqlalchemy import text
import asyncio


@task
def run_after_loop_task() -> str:
    """
    Execute a shell command to display the current user.
    """
    command = "echo `whoami`"
    try:
        result = subprocess.run(
            command,
            shell=True,
            check=True,
            capture_output=True,
            text=True
        )
        return result.stdout.strip()
    except subprocess.CalledProcessError as e:
        raise RuntimeError(f"Shell command failed: {e.stderr}")


@task
def hive_script_task() -> None:
    """
    Execute Hive database operations including database creation,
    table creation, and data insertion.
    """
    # Using SqlAlchemyConnector for Hive connection.
    # Assumes a pre-configured block named 'hive-local'.
    # The Hive dialect may require additional SQLAlchemy extensions.
    hql_query = """
    create database if not exists mydb;
    CREATE TABLE IF NOT EXISTS mydb.test_af(`test` int);
    insert into mydb.test_af values (2);
    """
    try:
        with SqlAlchemyConnector.load("hive-local").engine.connect() as conn:
            # Split queries as some drivers may not support multi-statement execution.
            for statement in hql_query.split(';'):
                if statement.strip():
                    conn.execute(text(statement))
            conn.commit()
    except Exception as e:
        raise RuntimeError(f"Hive SQL execution failed: {e}")


@flow(name="hive_script")
def hive_script_flow() -> None:
    """
    Linear workflow: shell command execution followed by Hive database operations.
    """
    # Step 1: Execute shell command
    user_result = run_after_loop_task()
    print(f"Current user: {user_result}")

    # Step 2: Execute Hive SQL operations
    hive_script_task()


if __name__ == "__main__":
    # Schedule: cron expression 00 1 * * * (daily at 1:00 AM)
    # For production scheduling, deploy via `prefect deployment build`.
    hive_script_flow()