import subprocess
from dagster import op, job, resource

@resource
def hive_connection_resource():
    """Minimal stub for Hive database connection resource."""
    return {"connection_type": "hive", "host": "localhost", "port": 10000}

@op
def run_after_loop():
    """Execute a shell command to display the current user."""
    result = subprocess.run('echo `whoami`', shell=True, capture_output=True, text=True, check=True)
    return result.stdout.strip()

@op(required_resource_keys={"hive_conn"})
def hive_script_task(hql_query: str, context):
    """Execute Hive database operations including database creation, table creation, and data insertion."""
    conn = context.resources.hive_conn
    # In production, this would use a DB-API connection from conn to execute the query.
    # For local execution, we fall back to the Hive CLI or a mock print.
    try:
        subprocess.run(["hive", "-e", hql_query], check=True)
    except FileNotFoundError:
        print(f"[Mock] Executing HQL query with connection {conn}:\n{hql_query}")
    return "mydb.test_af"

@job(resource_defs={"hive_conn": hive_connection_resource()})
def hive_script():
    """Linear workflow: run_after_loop -> hive_script_task"""
    run_after_loop()
    hive_script_task(
        hql_query="create database if not exists mydb; CREATE TABLE IF NOT EXISTS mydb.test_af(`test` int); insert into mydb.test_af values (2);"
    )

if __name__ == "__main__":
    hive_script.execute_in_process()