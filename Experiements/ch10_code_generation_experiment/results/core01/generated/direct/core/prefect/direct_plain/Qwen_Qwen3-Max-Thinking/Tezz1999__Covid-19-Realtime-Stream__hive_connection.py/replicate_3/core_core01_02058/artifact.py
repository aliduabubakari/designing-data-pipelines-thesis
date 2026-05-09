from prefect import flow, task
import subprocess
import sqlite3  # Placeholder for Hive; in practice, use impyla, pyhive, etc.


@task
def run_after_loop():
    """Execute a shell command to display the current user."""
    result = subprocess.run(["whoami"], capture_output=True, text=True, check=True)
    print(f"Current user: {result.stdout.strip()}")


@task
def hive_script_task():
    """
    Execute Hive database operations: create database, create table, and insert data.
    Note: This uses sqlite3 as a placeholder. In a real Hive environment,
    replace with a proper Hive client (e.g., pyhive, impyla).
    """
    hql_query = """
    create database if not exists mydb;
    CREATE TABLE IF NOT EXISTS mydb.test_af(`test` int);
    insert into mydb.test_af values (2);
    """
    # Placeholder: simulate Hive execution
    # In production, connect to HiveServer2 and execute the HQL
    print("Executing Hive operations (simulated):")
    print(hql_query)


@flow
def hive_script():
    """
    Linear Prefect flow that first runs a shell command to get the current user,
    then executes Hive DDL/DML operations.
    """
    run_after_loop()
    hive_script_task()


if __name__ == "__main__":
    # To schedule this flow via Prefect, deploy with:
    # prefect deployment build hive_connection.py:hive_script -n hive_script_deployment --cron "0 1 * * *"
    hive_script()