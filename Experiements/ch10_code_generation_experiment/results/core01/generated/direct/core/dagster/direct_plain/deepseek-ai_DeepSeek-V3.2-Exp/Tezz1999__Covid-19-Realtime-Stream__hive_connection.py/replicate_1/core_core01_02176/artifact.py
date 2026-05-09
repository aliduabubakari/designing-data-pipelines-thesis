import subprocess
from dagster import job, op, resource
from contextlib import contextmanager
from typing import Dict, Any

# Minimal resource stub for Hive connection
class HiveResource:
    def __init__(self, config: Dict[str, Any]):
        self.config = config

    def execute_query(self, query: str) -> None:
        # In a real implementation, this would use PyHive or similar
        print(f"Executing Hive query: {query}")
        # Simulate successful execution
        print("Query executed successfully")

@resource(config_schema={"host": str, "port": int, "username": str})
def hive_resource(context):
    return HiveResource(context.resource_config)

@op
def run_after_loop(context) -> str:
    """Execute shell command to display current user."""
    bash_command = "echo `whoami`"
    context.log.info(f"Running shell command: {bash_command}")
    
    try:
        result = subprocess.run(
            bash_command,
            shell=True,
            check=True,
            capture_output=True,
            text=True
        )
        output = result.stdout.strip()
        context.log.info(f"Command output: {output}")
        return output
    except subprocess.CalledProcessError as e:
        context.log.error(f"Command failed with error: {e.stderr}")
        raise

@op(required_resource_keys={"hive"})
def hive_script_task(context, previous_output: str) -> str:
    """Execute Hive database operations."""
    hql_query = """
    create database if not exists mydb;
    CREATE TABLE IF NOT EXISTS mydb.test_af(`test` int);
    insert into mydb.test_af values (2);
    """
    
    context.log.info("Executing Hive operations")
    context.resources.hive.execute_query(hql_query)
    
    # Return the table name as output artifact
    table_name = "mydb.test_af"
    context.log.info(f"Hive table created: {table_name}")
    return table_name

@job(resource_defs={"hive": hive_resource})
def hive_script():
    """Linear workflow: shell command -> Hive operations."""
    user_output = run_after_loop()
    hive_script_task(user_output)

if __name__ == "__main__":
    # Minimal configuration for local execution
    config = {
        "resources": {
            "hive": {
                "config": {
                    "host": "localhost",
                    "port": 10000,
                    "username": "hive"
                }
            }
        }
    }
    
    result = hive_script.execute_in_process(run_config=config)
    print(f"Job completed with result: {result.success}")