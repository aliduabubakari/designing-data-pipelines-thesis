import subprocess
from dagster import job, op, get_dagster_logger
import hive

@op
def run_after_loop():
    """Execute a shell command to display the current user."""
    logger = get_dagster_logger()
    bash_command = "echo `whoami`"
    try:
        result = subprocess.run(
            bash_command,
            shell=True,
            capture_output=True,
            text=True,
            check=True
        )
        logger.info(f"Shell command executed successfully: {result.stdout.strip()}")
        return result.stdout.strip()
    except subprocess.CalledProcessError as e:
        logger.error(f"Shell command failed: {e.stderr}")
        raise

@op
def hive_script_task(run_after_loop_output):
    """Execute Hive database operations including database creation, table creation, and data insertion."""
    logger = get_dagster_logger()
    
    hql_query = """
    create database if not exists mydb;
    CREATE TABLE IF NOT EXISTS mydb.test_af(`test` int);
    insert into mydb.test_af values (2);
    """
    
    try:
        # Assuming hive module provides a connection context manager
        with hive.connect('hive_local') as conn:
            cursor = conn.cursor()
            # Split queries and execute sequentially
            queries = [q.strip() for q in hql_query.split(';') if q.strip()]
            for query in queries:
                cursor.execute(query)
            conn.commit()
            logger.info("Hive operations completed successfully")
            return "mydb.test_af"
    except Exception as e:
        logger.error(f"Hive operations failed: {e}")
        raise

@job
def hive_script():
    hive_script_task(run_after_loop())

if __name__ == "__main__":
    hive_script.execute_in_process()