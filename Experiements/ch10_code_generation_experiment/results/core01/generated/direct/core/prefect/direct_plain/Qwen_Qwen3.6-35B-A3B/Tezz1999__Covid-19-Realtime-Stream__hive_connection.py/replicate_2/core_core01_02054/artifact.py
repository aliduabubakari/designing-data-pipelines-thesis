from prefect import flow, task
import subprocess

@task(name="run_after_loop")
def run_after_loop():
    """Execute a shell command to display the current user."""
    result = subprocess.run(["bash", "-c", "echo `whoami`"], capture_output=True, text=True, check=True)
    return result.stdout.strip()

@task(name="hive_script_task")
def hive_script_task():
    """Execute Hive database operations including database creation, table creation, and data insertion."""
    hql_query = (
        "create database if not exists mydb; "
        "CREATE TABLE IF NOT EXISTS mydb.test_af(`test` int); "
        "insert into mydb.test_af values (2);"
    )
    # Execute HQL against the Hive resource.
    # In production, replace with a proper Hive connection (e.g., pyhive, JDBC, or orchestrator-native SQL task).
    result = subprocess.run(["hive", "-e", hql_query], capture_output=True, text=True, check=True)
    return result.stdout.strip()

@flow(name="hive_script")
def hive_pipeline():
    """
    Linear workflow: run_after_loop -> hive_script_task
    Schedule: cron 00 1 * * * (1:00 AM daily)
    Deployment note: Use `prefect deploy` with a cron schedule expression of "00 1 * * *" to automate execution.
    """
    run_after_loop()
    hive_script_task()

if __name__ == "__main__":
    hive_pipeline()