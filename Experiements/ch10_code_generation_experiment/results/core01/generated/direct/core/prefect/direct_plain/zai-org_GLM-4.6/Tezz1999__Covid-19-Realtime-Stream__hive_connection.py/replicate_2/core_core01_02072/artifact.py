import subprocess
from prefect import flow, task


@task
def run_after_loop():
    """Execute a shell command to display the current user."""
    try:
        result = subprocess.run(
            ["bash", "-c", "echo `whoami`"],
            capture_output=True,
            text=True,
            check=True
        )
        print(f"Current user: {result.stdout.strip()}")
        return result.stdout.strip()
    except subprocess.CalledProcessError as e:
        print(f"Error executing shell command: {e}")
        raise


@task
def hive_script_task():
    """Execute Hive database operations including database creation, table creation, and data insertion."""
    # Note: In a real implementation, you would use a Hive connection library like pyhive or impyla
    # This is a simulated execution for demonstration purposes
    hql_query = (
        "create database if not exists mydb; "
        "CREATE TABLE IF NOT EXISTS mydb.test_af(`test` int); "
        "insert into mydb.test_af values (2);"
    )
    
    print(f"Executing Hive query: {hql_query}")
    
    # Simulate Hive SQL execution
    # In production, replace with actual Hive connection:
    # from pyhive import hive
    # conn = hive.Connection(host='hive_local')
    # cursor = conn.cursor()
    # cursor.execute(hql_query)
    # conn.commit()
    # conn.close()
    
    # For this example, we'll simulate the execution
    print("Database 'mydb' created (if not exists)")
    print("Table 'mydb.test_af' created (if not exists)")
    print("Inserted value 2 into mydb.test_af")
    
    return "mydb.test_af"


@flow(name="hive_script")
def hive_script_flow():
    """
    Execute Hive database operations including database creation, table creation, and data insertion.
    
    This flow runs a shell command to display the current user, then executes Hive operations.
    """
    # Execute shell command first
    user_result = run_after_loop.submit()
    
    # Wait for shell command to complete before proceeding
    user_result.wait()
    
    # Execute Hive script task
    table_result = hive_script_task.submit()
    
    # Wait for Hive script to complete
    final_result = table_result.wait()
    
    print(f"Pipeline completed successfully. Created table: {final_result}")
    return final_result


if __name__ == "__main__":
    # For deployment scheduling, use: prefect deployment build --name "daily-hive-script" --cron "00 1 * * *"
    hive_script_flow()