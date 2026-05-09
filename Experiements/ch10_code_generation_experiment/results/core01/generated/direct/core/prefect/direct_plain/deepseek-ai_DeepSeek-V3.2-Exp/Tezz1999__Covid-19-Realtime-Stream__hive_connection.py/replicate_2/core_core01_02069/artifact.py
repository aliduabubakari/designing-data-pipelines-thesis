import subprocess
import sys
from typing import Optional
from prefect import flow, task
from prefect.logging import get_run_logger
from prefect_sqlalchemy import SqlAlchemyConnector

@task
def run_after_loop_task():
    """
    Execute a shell command to display the current user.
    """
    logger = get_run_logger()
    command = "echo `whoami`"
    logger.info(f"Executing shell command: {command}")
    try:
        result = subprocess.run(
            command,
            shell=True,
            check=True,
            capture_output=True,
            text=True
        )
        logger.info(f"Command output: {result.stdout.strip()}")
        return result.stdout.strip()
    except subprocess.CalledProcessError as e:
        logger.error(f"Shell command failed with error: {e.stderr}")
        raise

@task
def hive_script_task():
    """
    Execute Hive database operations including database creation, table creation, and data insertion.
    """
    logger = get_run_logger()
    hql_query = """
    create database if not exists mydb;
    CREATE TABLE IF NOT EXISTS mydb.test_af(`test` int);
    insert into mydb.test_af values (2);
    """
    logger.info("Executing Hive SQL query")
    try:
        # Using SqlAlchemyConnector for Hive connection
        # Assumes a pre-configured SqlAlchemyConnector block named 'hive_local'
        with SqlAlchemyConnector.load("hive_local") as connector:
            # Execute the multi-statement query
            # Note: Some drivers may require splitting statements
            result = connector.execute(hql_query)
            logger.info("Hive SQL query executed successfully")
            # Return a success indicator
            return True
    except Exception as e:
        logger.error(f"Hive SQL query failed with error: {e}")
        raise

@flow(name="hive_script")
def hive_script_flow():
    """
    Simple linear workflow with two steps: a shell command execution followed by Hive database operations.
    """
    logger = get_run_logger()
    logger.info("Starting hive_script flow")
    
    # Step 1: Execute shell command
    shell_result = run_after_loop_task()
    
    # Step 2: Execute Hive database operations
    hive_result = hive_script_task()
    
    logger.info("hive_script flow completed")
    return {"shell_output": shell_result, "hive_success": hive_result}

if __name__ == "__main__":
    # Schedule: cron expression 00 1 * * * (runs daily at 1:00 AM)
    # For production scheduling, deploy this flow with a Prefect deployment.
    hive_script_flow()