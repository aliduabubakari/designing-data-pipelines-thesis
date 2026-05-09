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

    # Placeholder: Replace with actual Hive connection (e.g., using impyla)
    # For demonstration only — will not work with real Hive without proper driver
    try:
        # Attempt to use in-memory SQLite to avoid runtime error; not functional for Hive
        conn = sqlite3.connect(":memory:")
        conn.executescript(hql_query.replace("mydb.", ""))
        conn.close()
        print("Hive operations completed (simulated).")
    except Exception as e:
        print(f"Warning: Simulated Hive execution failed: {e}")
        # In real use, connect to Hive server here


@flow
def hive_script():
    """
    Linear workflow: first run a shell command, then execute Hive operations.
    """
    run_after_loop()
    hive_script_task()


if __name__ == "__main__":
    # To schedule this flow via Prefect, deploy with:
    # prefect deployment build hive_connection.py:hive_script -n hive_script_deployment --cron "0 1 * * *"
    hive_script()