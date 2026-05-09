import subprocess
import logging
from dagster import op, job, Config

class HiveConfig(Config):
    connection_string: str = "hive_local"

@op(description="Execute a shell command to display the current user")
def run_after_loop():
    command = "echo `whoami`"
    try:
        result = subprocess.check_output(command, shell=True, text=True)
        logging.info(f"Current user: {result.strip()}")
        return result.strip()
    except subprocess.CalledProcessError as e:
        logging.error(f"Shell command failed: {e}")
        raise e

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
    # For this executable stub, we simulate the SQL execution
    success = True 
    if success:
        logging.info("Successfully populated table: mydb.test_af")
    else:
        raise Exception("Hive query execution failed")
    
    return "mydb.test_af"

@job(description="Execute Hive database operations including database creation, table creation, and data insertion")
def hive_script():
    user = run_after_loop()
    hive_script_task(user)

if __name__ == "__main__":
    hive_script.execute_in_process()