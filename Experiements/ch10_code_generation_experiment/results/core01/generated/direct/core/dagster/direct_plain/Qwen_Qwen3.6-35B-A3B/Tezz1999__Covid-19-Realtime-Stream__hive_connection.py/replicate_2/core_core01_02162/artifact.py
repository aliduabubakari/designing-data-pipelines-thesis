import subprocess
import logging
from dagster import op, job, resource

@op
def run_after_loop(context):
    """Execute a shell command to display the current user."""
    result = subprocess.run(
        ["bash", "-c", "echo `whoami`"],
        capture_output=True,
        text=True,
        check=True
    )
    context.log.info(f"Shell command output: {result.stdout.strip()}")
    return result.stdout.strip()

@resource
def hive_resource():
    """Minimal resource stub providing a Hive database connection."""
    class HiveConnection:
        def execute(self, query: str):
            # In production, this would use pyhive, sqlalchemy, or similar.
            # For local execution without a real Hive server, we log the query.
            logging.info(f"Executing HQL query: {query}")
            return True
    return HiveConnection()

@op(config_schema={"hql_query": str})
def hive_script_task(context, hive_conn):
    """Execute Hive database operations including database creation, table creation, and data insertion."""
    query = context.op_config["hql_query"]
    hive_conn.execute(query)
    context.log.info("Hive operations completed successfully. Table: mydb.test_af")
    return "mydb.test_af"

@job(
    resource_defs={"hive_conn": hive_resource},
    name="hive_script"
)
def hive_pipeline():
    """Linear workflow: run_after_loop -> hive_script_task"""
    run_after_loop()
    hive_script_task()

if __name__ == "__main__":
    hive_pipeline.execute_in_process()