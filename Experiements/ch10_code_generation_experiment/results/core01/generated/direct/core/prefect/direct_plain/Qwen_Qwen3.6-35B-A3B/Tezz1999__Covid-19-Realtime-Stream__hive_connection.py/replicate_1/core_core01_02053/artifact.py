from prefect import flow, task
import subprocess

@task(name="run_after_loop")
def run_after_loop() -> str:
    """Execute a shell command to display the current user."""
    cmd = ["bash", "-c", "echo `whoami`"]
    result = subprocess.run(cmd, capture_output=True, text=True, check=True)
    return result.stdout.strip()

@task(name="hive_script_task")
def hive_script_task(shell_output: str) -> str:
    """Execute Hive database operations including database creation, table creation, and data insertion."""
    query = (
        "create database if not exists mydb; "
        "CREATE TABLE IF NOT EXISTS mydb.test_af(`test` int); "
        "insert into mydb.test_af values (2);"
    )
    # Mechanism: sql_query
    # Using Hive CLI via subprocess. In production, consider using pyhive or sqlalchemy 
    # to execute SQL against a database connection/resource directly.
    cmd = ["hive", "-e", query]
    result = subprocess.run(cmd, capture_output=True, text=True, check=True)
    return result.stdout.strip()

@flow(name="hive_script")
def hive_pipeline():
    """
    Linear workflow: run shell command -> execute Hive SQL.
    
    Scheduling Note: To schedule this flow with cron expression '00 1 * * *', 
    create a Prefect deployment and configure the cron schedule in the deployment 
    YAML or via the Prefect UI: prefect deployment run hive_pipeline --schedule "00 1 * * *"
    """
    shell_result = run_after_loop()
    hive_script_task(shell_result)

if __name__ == "__main__":
    hive_pipeline()