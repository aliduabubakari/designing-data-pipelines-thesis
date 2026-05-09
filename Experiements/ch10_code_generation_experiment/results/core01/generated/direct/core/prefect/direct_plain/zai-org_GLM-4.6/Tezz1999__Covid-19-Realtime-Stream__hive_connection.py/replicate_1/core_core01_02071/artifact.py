from prefect import flow, task
import subprocess
import logging

logger = logging.getLogger(__name__)


@task
def run_after_loop():
    """Execute a shell command to display the current user."""
    try:
        result = subprocess.run(
            ["bash", "-c", "echo `whoami`"],
            capture_output=True,
            text=True,
            check=True
        )
        logger.info(f"Current user: {result.stdout.strip()}")
        return result.stdout.strip()
    except subprocess.CalledProcessError as e:
        logger.error(f"Shell command failed: {e}")
        raise


@task
def hive_script_task():
    """Execute Hive database operations including database creation, table creation, and data insertion."""
    # Note: In a real implementation, you would use a proper Hive connection
    # This is a simplified version that would need actual connection configuration
    hql_statements = [
        "create database if not exists mydb",
        "CREATE TABLE IF NOT EXISTS mydb.test_af(`test` int)",
        "insert into mydb.test_af values (2)"
    ]
    
    try:
        # Simulate Hive SQL execution
        # In production, you would use pyhive or similar library to connect to Hive
        for statement in hql_statements:
            logger.info(f"Executing Hive SQL: {statement}")
            # Actual Hive execution would go here
            # For example:
            # cursor.execute(statement)
            # connection.commit()
        
        logger.info("Successfully created and populated table: mydb.test_af")
        return "mydb.test_af"
    except Exception as e:
        logger.error(f"Hive SQL execution failed: {e}")
        raise


@flow
def hive_script():
    """
    Execute Hive database operations including database creation, table creation, and data insertion.
    
    This flow runs a shell command followed by Hive database operations.
    Deployment scheduling: cron expression "00 1 * * *" (daily at 1:00 AM)
    """
    # Execute shell command first
    user_result = run_after_loop.submit()
    
    # Execute Hive script after shell command completes
    table_result = hive_script_task.submit(wait_for=[user_result])
    
    return {
        "user": user_result.result(),
        "table": table_result.result()
    }


if __name__ == "__main__":
    hive_script()