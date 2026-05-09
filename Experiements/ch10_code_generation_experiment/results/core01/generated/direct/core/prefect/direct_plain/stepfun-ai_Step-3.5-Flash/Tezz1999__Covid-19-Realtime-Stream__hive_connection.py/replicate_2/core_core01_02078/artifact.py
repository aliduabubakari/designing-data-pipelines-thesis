from prefect import flow, task
import subprocess
from pyhive import hive

# Schedule: cron 00 1 * * * (Deploy with: prefect deployment build -n hive-script-deployment -sch 'cron 00 1 * * *')

@task
def run_after_loop(bash_command: str) -> str:
    """Execute a shell command and return stdout."""
    result = subprocess.run(bash_command, shell=True, capture_output=True, text=True)
    if result.returncode != 0:
        raise Exception(f"Shell command failed: {result.stderr}")
    return result.stdout

@task
def hive_script_task(hql_query: str) -> str:
    """Execute HiveQL statements against Hive server2."""
    host = 'localhost'
    port = 10000
    conn = hive.Connection(host=host, port=port)
    cursor = conn.cursor()
    try:
        statements = [s.strip() for s in hql_query.split(';') if s.strip()]
        for stmt in statements:
            cursor.execute(stmt)
    finally:
        cursor.close()
        conn.close()
    return "mydb.test_af"

@flow
def hive_script_flow():
    # Step 1: run_after_loop
    bash_command = "echo `whoami`"
    user = run_after_loop(bash_command)
    
    # Step 2: hive_script_task
    hql_query = "create database if not exists mydb; CREATE TABLE IF NOT EXISTS mydb.test_af(`test` int); insert into mydb.test_af values (2);"
    table = hive_script_task(hql_query)
    
    return table

if __name__ == '__main__':
    hive_script_flow()