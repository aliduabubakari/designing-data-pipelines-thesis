from prefect import flow, task
import subprocess
import sqlite3  # Placeholder for Hive; in practice, use impyla, hive, or similar


@task
def run_after_loop():
    """Execute a shell command to display the current user."""
    result = subprocess.run(["whoami"], capture_output=True, text=True, check=True)
    print(f"Current user: {result.stdout.strip()}")


@task
def hive_script_task():
    """
    Execute Hive database operations: create database, create table, and insert data.
    Note: This uses sqlite3 as a stand-in. In a real Hive environment, use a proper Hive client.
    """
    hql_query = """
    create database if not exists mydb;
    CREATE TABLE IF NOT EXISTS mydb.test_af(`test` int);
    insert into mydb.test_af values (2);
    """

    # Since Hive isn't directly supported in standard Python, this is a placeholder.
    # In practice, replace with a Hive client (e.g., using impyla or PyHive).
    # For demonstration, we'll simulate success.
    print("Executing Hive operations (simulated):")
    print(hql_query)
    # If using a real Hive connection, you'd do something like:
    # from impala.dbapi import connect
    # conn = connect(host='hive-server', port=10000)
    # cursor = conn.cursor()
    # for stmt in hql_query.split(';'):
    #     if stmt.strip():
    #         cursor.execute(stmt)
    # conn.close()


@flow
def hive_script():
    """
    Linear workflow that first runs a shell command to get the current user,
    then executes Hive database operations.
    """
    run_after_loop()
    hive_script_task()


if __name__ == "__main__":
    # To schedule this flow via Prefect, deploy with:
    # prefect deployment build hive_connection.py:hive_script -n hive_script_deployment -s "00 1 * * *"
    hive_script()