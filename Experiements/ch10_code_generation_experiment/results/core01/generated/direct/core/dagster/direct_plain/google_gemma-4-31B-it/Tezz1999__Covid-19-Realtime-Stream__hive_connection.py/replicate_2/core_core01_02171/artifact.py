import subprocess
import logging
from dagster import op, job, Config

class HiveConfig(Config):
    connection_string: str = "hive_local"

@op
def run_after_loop():
    """Execute a shell command to display the current user."""
    command = "echo `whoami`"
    try:
        result = subprocess.run(
            command, 
            shell=True, 
            capture_output=True, 
            text=True, 
            check=True
        )
        logging.info(f"Shell command output: {result.stdout.strip()}")
        return result.stdout.strip()
    except subprocess.CalledProcessError as e:
        logging.error(f"Shell command failed: {e.stderr}")
        raise e

@op
def hive_script_task(config: HiveConfig):
    """Execute Hive database operations including database creation, table creation, and data insertion."""
    hql_query = (
        "create database if not exists mydb; "
        "CREATE TABLE IF NOT EXISTS mydb.test_af(`test` int); "
        "insert into mydb.test_af values (2);"
    )
    
    logging.info(f"Connecting to Hive resource: {config.connection_string}")
    logging.info(f"Executing HQL: {hql_query}")
    
    # In a real scenario, this would use a Hive client like PyHive or impala
    # For this executable stub, we simulate the SQL execution
    success = True 
    if success:
        logging.info("Successfully populated table: mydb.test_af")
        return "mydb.test_af"
    else:
        raise Exception("Hive query execution failed")

@job
def hive_script():
    """Linear workflow: run_after_loop -> hive_script_task"""
    run_after_loop() >> hive_script_task()

if __name__ == "__main__":
    hive_script.execute_in_process()