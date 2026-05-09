from dagster import job, op, configurable, In, Out
from dagster._core.storage.db_io_manager import default_db_io_manager
import subprocess
import logging


@op
def run_after_loop() -> str:
    """Execute a shell command to display the current user."""
    try:
        result = subprocess.run(
            ["echo", "`whoami`"],
            capture_output=True,
            text=True,
            check=True
        )
        logging.info(f"Shell command output: {result.stdout.strip()}")
        return result.stdout.strip()
    except subprocess.CalledProcessError as e:
        logging.error(f"Shell command failed: {e}")
        raise


@configurable
@op(required_resource_keys={"hive"})
def hive_script_task(context) -> None:
    """Execute Hive database operations including database creation, table creation, and data insertion."""
    hql_query = (
        "create database if not exists mydb; "
        "CREATE TABLE IF NOT EXISTS mydb.test_af(`test` int); "
        "insert into mydb.test_af values (2);"
    )
    
    try:
        # Execute Hive query using the Hive resource
        context.resources.hive.execute_query(hql_query)
        logging.info("Hive operations completed successfully")
    except Exception as e:
        logging.error(f"Hive query execution failed: {e}")
        raise


@job(
    resource_defs={
        "hive": default_db_io_manager.configured(
            {
                "engine": {
                    "dialect": "hive",
                    "driver": "pyhive",
                    "host": "localhost",
                    "port": 10000,
                    "database": "default",
                }
            }
        )
    }
)
def hive_script():
    """Execute Hive database operations including database creation, table creation, and data insertion."""
    user_output = run_after_loop()
    hive_script_task()


if __name__ == "__main__":
    result = hive_script.execute_in_process()