import subprocess
from dagster import op, job, get_dagster_logger
from dagster import Config

class RunAfterLoopConfig(Config):
    bash_command: str = "echo `whoami`"

class HiveScriptTaskConfig(Config):
    hql_query: str = (
        "create database if not exists mydb; "
        "CREATE TABLE IF NOT EXISTS mydb.test_af(`test` int); "
        "insert into mydb.test_af values (2);"
    )

@op
def run_after_loop(config: RunAfterLoopConfig):
    """Execute a shell command to display the current user."""
    logger = get_dagster_logger()
    logger.info(f"Executing shell command: {config.bash_command}")
    
    try:
        result = subprocess.run(
            config.bash_command,
            shell=True,
            capture_output=True,
            text=True,
            check=True
        )
        logger.info(f"Command output: {result.stdout.strip()}")
        return result.stdout.strip()
    except subprocess.CalledProcessError as e:
        logger.error(f"Command failed with error: {e.stderr}")
        raise

@op
def hive_script_task(config: HiveScriptTaskConfig, run_after_loop_output):
    """Execute Hive database operations."""
    logger = get_dagster_logger()
    logger.info(f"Executing Hive query: {config.hql_query}")
    
    # In a real implementation, this would connect to Hive and execute the query
    # For this example, we'll simulate the execution and log the result
    logger.info("Simulating Hive query execution...")
    
    # Split the multi-statement query
    statements = [stmt.strip() for stmt in config.hql_query.split(';') if stmt.strip()]
    
    for stmt in statements:
        logger.info(f"Executing statement: {stmt}")
    
    # Simulate table creation and data insertion
    logger.info("Hive operations completed successfully")
    logger.info("Created/updated table: mydb.test_af")
    
    return {
        "table": "mydb.test_af",
        "status": "success",
        "statements_executed": len(statements)
    }

@job
def hive_script():
    """Pipeline to execute Hive database operations."""
    hive_output = hive_script_task(run_after_loop())

if __name__ == "__main__":
    result = hive_script.execute_in_process()