import subprocess
from prefect import flow, task
from pyhive import hive
from thrift.transport import THttpClient


@task
def run_after_loop():
    """Execute a shell command to display the current user."""
    command = "echo `whoami`"
    result = subprocess.run(command, shell=True, capture_output=True, text=True)
    if result.returncode != 0:
        raise RuntimeError(f"Shell command failed: {result.stderr}")
    return result.stdout.strip()


@task
def hive_script_task():
    """Execute Hive database operations including database creation, table creation, and data insertion."""
    hql_query = (
        "create database if not exists mydb; "
        "CREATE TABLE IF NOT EXISTS mydb.test_af(`test` int); "
        "insert into mydb.test_af values (2);"
    )
    
    # Connect to Hive
    transport = THttpClient.THttpClient("http://localhost:10000/cliservice")
    conn = hive.Connection(thrift_transport=transport)
    
    try:
        cursor = conn.cursor()
        cursor.execute(hql_query)
        conn.commit()
        return "Hive operations completed successfully"
    except Exception as e:
        conn.rollback()
        raise RuntimeError(f"Hive query failed: {str(e)}")
    finally:
        conn.close()


@flow(name="hive_script")
def hive_script_flow():
    """Execute Hive database operations with prerequisite shell command."""
    # Step 1: Execute shell command
    user_output = run_after_loop()
    
    # Step 2: Execute Hive operations (depends on shell command completion)
    hive_result = hive_script_task()
    
    return {
        "user": user_output,
        "hive_result": hive_result
    }


if __name__ == "__main__":
    # For deployment scheduling: This flow can be scheduled with cron expression "00 1 * * *" (1 AM daily)
    hive_script_flow()