from prefect import flow, task
import subprocess

# This flow is scheduled to run daily at 1:00 AM via cron: 00 1 * * *
# Deploy with: prefect deployment build flow.py:hive_flow -n "hive-deployment" -c "cron 00 1 * * *"

@task
def run_after_loop():
    """Execute shell command to display current user."""
    # Using bash -c to execute the command with backticks
    result = subprocess.run(
        ['bash', '-c', 'echo `whoami`'],
        capture_output=True,
        text=True
    )
    print(f"Current user: {result.stdout.strip()}")
    return result.stdout.strip()

@task
def hive_script_task():
    """Execute Hive database operations: create DB, create table, insert data."""
    try:
        from pyhive import hive
    except ImportError:
        raise ImportError(
            "pyhive package required. Install with: pip install pyhive thrift"
        )
    
    # Connect to Hive (adjust host/port as needed for your environment)
    conn = hive.Connection(host='localhost', port=10000)
    cursor = conn.cursor()
    
    hql_query = (
        "create database if not exists mydb; "
        "CREATE TABLE IF NOT EXISTS mydb.test_af(`test` int); "
        "insert into mydb.test_af values (2);"
    )
    
    # Split multi-statement HQL and execute each
    statements = [
        stmt.strip() 
        for stmt in hql_query.split(';') 
        if stmt.strip()
    ]
    
    for stmt in statements:
        cursor.execute(stmt)
        print(f"Executed: {stmt[:50]}...")
    
    cursor.close()
    conn.close()
    return "mydb.test_af"

@flow
def hive_flow():
    """Linear workflow: shell command -> Hive operations."""
    user = run_after_loop()
    table = hive_script_task()
    print(f"Workflow complete. Created/populated table: {table}")
    return table

if __name__ == '__main__':
    hive_flow()