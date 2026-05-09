from dagster import op, job, schedule, In, Out
import subprocess
from typing import Dict, Any

# Define a Hive resource for database connection
class HiveResource:
    def __init__(self, config: Dict[str, Any]):
        self.host = config.get("host", "localhost")
        self.port = config.get("port", 10000)
        self.database = config.get("database", "default")
    
    def execute_query(self, query: str) -> None:
        # This is a stub - in real implementation, you'd use pyhive or similar
        print(f"Executing Hive query on {self.host}:{self.port}")
        print(f"Query: {query}")
        # Simulate execution
        return None

@op
def run_after_loop() -> str:
    """
    Execute a shell command to display the current user
    """
    try:
        result = subprocess.run(['echo', '`whoami`'], capture_output=True, text=True, shell=True)
        output = result.stdout.strip()
        print(f"Current user: {output}")
        return output
    except subprocess.CalledProcessError as e:
        print(f"Error executing shell command: {e}")
        raise

@op(required_resource_keys={"hive"})
def hive_script_task(context) -> None:
    """
    Execute Hive database operations including database creation, table creation, and data insertion
    """
    hive_resource = context.resources.hive
    
    # Execute the Hive query
    hql_query = (
        "create database if not exists mydb; "
        "CREATE TABLE IF NOT EXISTS mydb.test_af(`test` int); "
        "insert into mydb.test_af values (2);"
    )
    
    try:
        hive_resource.execute_query(hql_query)
        context.log.info("Successfully executed Hive script and created table mydb.test_af")
    except Exception as e:
        context.log.error(f"Error executing Hive query: {e}")
        raise

@job(resource_defs={"hive": HiveResource})
def hive_script():
    """
    Linear workflow: shell command execution followed by Hive database operations
    """
    user_output = run_after_loop()
    hive_script_task()

@schedule(cron_expression="00 1 * * *", job=hive_script, execution_timezone="UTC")
def daily_hive_script_schedule():
    """
    Daily schedule to run the Hive script at 1 AM UTC
    """
    return {}

if __name__ == "__main__":
    # Execute the job locally for testing
    result = hive_script.execute_in_process(
        run_config={
            "resources": {
                "hive": {
                    "config": {
                        "host": "localhost",
                        "port": 10000,
                        "database": "default"
                    }
                }
            }
        }
    )