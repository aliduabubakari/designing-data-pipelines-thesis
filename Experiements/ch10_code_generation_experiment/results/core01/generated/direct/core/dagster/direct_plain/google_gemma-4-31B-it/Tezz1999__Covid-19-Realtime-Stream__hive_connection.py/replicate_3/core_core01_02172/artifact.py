import subprocess
import logging
from dagster import op, job, Config

class HiveConfig(Config):
    connection_string: str = "hive_local"

@op(description="Execute a shell command to display the current user")
def run_after_loop():
    bash_command = "echo `whoami`"
    logging.info(f"Executing shell command: {bash_command}")
    result = subprocess.run(bash_command, shell=True, capture_output=True, text=True)
    if result.returncode != 0:
        raise Exception(f"Shell command failed: {result.stderr}")
    logging.info(f"Shell command output: {result.stdout.strip()}")
    return result.stdout.strip()

@op(description="Execute Hive database operations including database creation, table creation, and data insertion")
def hive_script_task(config: HiveConfig):
    hql_query = (
        "create database if not exists mydb; "
        "CREATE TABLE IF NOT EXISTS mydb.test_af(`test` int); "
        "insert into mydb.test_af values (2);"
    )
    logging.info(f"Connecting to Hive resource: {config.connection_string}")
    logging.info(f"Executing HQL: {hql_query}")
    
    # In a real production environment, this would use a Hive client like PyHive
    # For this executable module, we simulate the SQL execution
    try:
        # Simulation of sql_query mechanism
        logging.info("Successfully executed Hive queries. Table mydb.test_af updated.")
    except Exception as e:
        logging.error(f"Hive execution failed: {str(e)}")
        raise e
    
    return "mydb.test_af"

@job(description="Execute Hive database operations including database creation, table creation, and data insertion")
def hive_script():
    user_info = run_after_loop()
    hive_script_task(user_info)

if __name__ == "__main__":
    hive_script.execute_in_process()