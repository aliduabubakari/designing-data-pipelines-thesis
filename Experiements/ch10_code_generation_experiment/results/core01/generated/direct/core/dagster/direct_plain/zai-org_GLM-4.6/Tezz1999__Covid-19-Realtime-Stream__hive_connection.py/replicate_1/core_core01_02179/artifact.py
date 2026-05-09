from dagster import job, op, ConfigurableResource, schedule
import subprocess
from typing import Any


class HiveResource(ConfigurableResource):
    """Resource for connecting to Hive database."""

    def execute_query(self, query: str) -> Any:
        """Execute a Hive query."""
        # This is a stub implementation - in practice, you would use
        # pyhive or similar library to connect to Hive
        print(f"Executing Hive query: {query}")
        return {"status": "success", "rows_affected": 1}


@op
def run_after_loop() -> str:
    """Execute a shell command to display the current user."""
    command = "echo `whoami`"
    result = subprocess.run(command, shell=True, capture_output=True, text=True)
    if result.returncode != 0:
        raise RuntimeError(f"Command failed: {result.stderr}")
    return result.stdout.strip()


@op(required_resource_keys={"hive"})
def hive_script_task(context) -> dict:
    """Execute Hive database operations including database creation, table creation, and data insertion."""
    hql_query = (
        "create database if not exists mydb; "
        "CREATE TABLE IF NOT EXISTS mydb.test_af(`test` int); "
        "insert into mydb.test_af values (2);"
    )
    
    hive_resource = context.resources.hive
    result = hive_resource.execute_query(hql_query)
    
    context.log.info(f"Hive operation completed. Result: {result}")
    return {"table": "mydb.test_af", "status": "created_and_populated"}


@job(resource_defs={"hive": HiveResource})
def hive_script():
    """Execute Hive database operations including database creation, table creation, and data insertion."""
    user = run_after_loop()
    return hive_script_task()


@schedule(cron_schedule="00 1 * * *", job=hive_script, execution_timezone="UTC")
def daily_hive_script_schedule():
    """Schedule to run the Hive script daily at 1:00 AM UTC."""
    return {}


if __name__ == "__main__":
    result = hive_script.execute_in_process()
    print(f"Job execution completed. Result: {result}")