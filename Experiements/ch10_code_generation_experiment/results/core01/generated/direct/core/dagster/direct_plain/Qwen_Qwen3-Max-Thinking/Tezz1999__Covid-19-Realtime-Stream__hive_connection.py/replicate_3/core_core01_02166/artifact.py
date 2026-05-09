import subprocess
from dagster import job, op, ResourceDefinition


@op
def run_after_loop():
    """Execute a shell command to display the current user."""
    result = subprocess.run(["bash", "-c", "echo `whoami`"], capture_output=True, text=True)
    result.check_returncode()
    return result.stdout.strip()


@op
def hive_script_task():
    """Execute Hive database operations: create DB, table, and insert data."""
    # Since Dagster doesn't have a built-in Hive resource, we simulate the SQL execution.
    # In practice, you'd use a Hive resource or connect via PyHive or similar.
    hql_query = """
    create database if not exists mydb;
    CREATE TABLE IF NOT EXISTS mydb.test_af(`test` int);
    insert into mydb.test_af values (2);
    """
    # Simulate execution
    print("Executing Hive query:")
    print(hql_query)
    # Normally, you'd connect to Hive here and execute the query
    return "mydb.test_af"


@job
def hive_script():
    """Linear job: run shell command then execute Hive operations."""
    hive_script_task(run_after_loop())


if __name__ == "__main__":
    hive_script.execute_in_process()