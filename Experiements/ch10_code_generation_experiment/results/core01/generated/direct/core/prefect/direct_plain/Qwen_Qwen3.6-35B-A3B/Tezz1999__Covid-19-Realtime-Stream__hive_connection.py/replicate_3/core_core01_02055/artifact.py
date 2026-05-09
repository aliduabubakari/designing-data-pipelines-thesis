from prefect import flow, task
import subprocess

@task(name="run_after_loop")
def run_after_loop() -> str:
    """Execute a shell command to display the current user."""
    result = subprocess.run("echo `whoami`", shell=True, capture_output=True, text=True, check=True)
    return result.stdout.strip()

@task(name="hive_script_task")
def hive_script_task() -> str:
    """Execute Hive database operations including database creation, table creation, and data insertion."""
    hql_query = (
        "create database if not exists mydb; "
        "CREATE TABLE IF NOT EXISTS mydb.test_af(`test` int); "
        "insert into mydb.test_af values (2);"
    )
    # Execute HiveQL via CLI. Assumes 'hive' is available in PATH.
    # For production, consider using pyhive or a dedicated database connection resource.
    result = subprocess.run(
        ["hive", "-e", hql_query],
        capture_output=True,
        text=True,
        check=True
    )
    return result.stdout.strip()

@flow(name="hive_script")
def hive_pipeline():
    # Linear topology: run_after_loop completes before hive_script_task starts
    run_after_loop()
    hive_script_task()

if __name__ == "__main__":
    hive_pipeline()

# Deployment Scheduling: Configure a cron schedule of "00 1 * * *" in your Prefect deployment
# using `prefect deployment create` or the UI to automate this batch workflow.