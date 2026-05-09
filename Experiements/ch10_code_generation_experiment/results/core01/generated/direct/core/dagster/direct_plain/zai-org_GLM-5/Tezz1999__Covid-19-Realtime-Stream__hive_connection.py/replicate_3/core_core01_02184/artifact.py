"""
Dagster Job: hive_script
Purpose: Execute Hive database operations including database creation, table creation, and data insertion
Pipeline ID: Tezz1999__Covid-19-Realtime-Stream__hive_connection.py
"""

import subprocess
from dagster import (
    job,
    op,
    schedule,
    Definitions,
    resource,
    OpExecutionContext,
    ScheduleEvaluationContext,
    RunRequest,
)


@resource
def hive_resource(init_context):
    """Stub Hive resource for database operations.
    In production, replace with actual Hive connection (e.g., pyhive, impala, or thrift client).
    """
    class HiveConnection:
        def execute(self, query: str):
            # Stub implementation - replace with actual Hive execution
            # Example: from pyhive import hive; connection = hive.connect(host, port)
            print(f"[HIVE] Executing query:\n{query}")
            return {"status": "success", "query": query}

    return HiveConnection()


@op
def run_after_loop(context: OpExecutionContext) -> str:
    """Execute a shell command to display the current user."""
    bash_command = "echo `whoami`"

    context.log.info(f"Executing shell command: {bash_command}")

    result = subprocess.run(
        bash_command,
        shell=True,
        capture_output=True,
        text=True,
        check=False,
    )

    if result.returncode != 0:
        raise Exception(f"Shell command failed with error: {result.stderr}")

    output = result.stdout.strip()
    context.log.info(f"Command output: {output}")

    return output


@op(required_resource_keys={"hive"})
def hive_script_task(context: OpExecutionContext, previous_output: str) -> str:
    """Execute Hive database operations including database creation, table creation, and data insertion."""
    hql_query = """create database if not exists mydb;
CREATE TABLE IF NOT EXISTS mydb.test_af(`test` int);
insert into mydb.test_af values (2);"""

    context.log.info(f"Previous step output: {previous_output}")
    context.log.info("Executing Hive operations...")

    # Execute the HQL query using the Hive resource
    result = context.resources.hive.execute(hql_query)

    context.log.info(f"Hive operation completed: {result}")

    # Return the table identifier as output artifact
    return "mydb.test_af"


@job(resource_defs={"hive": hive_resource})
def hive_script():
    """Execute Hive database operations in a linear workflow.
    
    Steps:
    1. run_after_loop - Execute shell command to display current user
    2. hive_script_task - Execute Hive database operations
    """
    shell_output = run_after_loop()
    hive_script_task(shell_output)


@schedule(cron_schedule="00 1 * * *", job=hive_script)
def hive_script_schedule(context: ScheduleEvaluationContext):
    """Schedule for hive_script job - runs daily at 1:00 AM."""
    return RunRequest(run_key=None)


defs = Definitions(
    jobs=[hive_script],
    schedules=[hive_script_schedule],
    resources={"hive": hive_resource},
)


if __name__ == "__main__":
    hive_script.execute_in_process()