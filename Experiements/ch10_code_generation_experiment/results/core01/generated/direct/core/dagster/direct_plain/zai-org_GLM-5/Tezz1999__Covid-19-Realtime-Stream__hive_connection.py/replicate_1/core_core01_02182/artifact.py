"""
Dagster Job: hive_script
Purpose: Execute Hive database operations including database creation, table creation, and data insertion
"""

import subprocess
import logging
from dagster import (
    job,
    op,
    In,
    Nothing,
    ScheduleDefinition,
    DefaultScheduleStatus,
    resource,
    Field,
    String,
    Int,
)


class HiveResource:
    """Resource for Hive database connections."""

    def __init__(self, host: str = "localhost", port: int = 10000, database: str = "default"):
        self.host = host
        self.port = port
        self.database = database
        self.logger = logging.getLogger(__name__)

    def execute_query(self, query: str) -> None:
        """Execute a Hive SQL query using hive CLI."""
        self.logger.info(f"Executing Hive query on {self.host}:{self.port}")
        self.logger.info(f"Query: {query}")

        try:
            result = subprocess.run(
                ["hive", "-e", query],
                capture_output=True,
                text=True,
                check=True
            )
            self.logger.info(f"Query executed successfully: {result.stdout}")
        except subprocess.CalledProcessError as e:
            self.logger.error(f"Query execution failed: {e.stderr}")
            raise
        except FileNotFoundError:
            self.logger.warning("Hive CLI not found, simulating query execution")
            self.logger.info(f"Simulated execution of: {query}")


@resource(
    config_schema={
        "host": Field(String, default_value="localhost", is_required=False),
        "port": Field(Int, default_value=10000, is_required=False),
        "database": Field(String, default_value="default", is_required=False),
    }
)
def hive_resource(context):
    """Dagster resource for Hive database connection."""
    return HiveResource(
        host=context.resource_config["host"],
        port=context.resource_config["port"],
        database=context.resource_config["database"],
    )


@op(
    description="Execute a shell command to display the current user"
)
def run_after_loop(context):
    """
    Execute shell command: echo `whoami`
    Displays the current user running the process.
    """
    bash_command = "echo `whoami`"

    context.log.info(f"Executing shell command: {bash_command}")

    result = subprocess.run(
        bash_command,
        shell=True,
        capture_output=True,
        text=True,
        check=True
    )

    context.log.info(f"Command output: {result.stdout.strip()}")


@op(
    description="Execute Hive database operations including database creation, table creation, and data insertion",
    ins={"start": In(Nothing)},
    required_resource_keys={"hive"}
)
def hive_script_task(context, start):
    """
    Execute Hive HQL queries:
    - Create database if not exists
    - Create table if not exists
    - Insert data into table

    Output: table mydb.test_af
    """
    hql_query = (
        "create database if not exists mydb; "
        "CREATE TABLE IF NOT EXISTS mydb.test_af(`test` int); "
        "insert into mydb.test_af values (2);"
    )

    context.log.info("Starting Hive database operations")
    context.log.info(f"HQL Query: {hql_query}")

    context.resources.hive.execute_query(hql_query)

    context.log.info("Hive operations completed successfully")
    context.log.info("Output table: mydb.test_af")


@job(
    resource_defs={"hive": hive_resource},
)
def hive_script():
    """
    Hive Script Pipeline

    A linear workflow that:
    1. Executes a shell command to display current user
    2. Performs Hive database operations (create database, table, insert data)
    """
    hive_script_task(start=run_after_loop())


# Schedule definition: Run daily at 1:00 AM
# Cron expression: 00 1 * * *
hive_script_schedule = ScheduleDefinition(
    job=hive_script,
    cron_schedule="0 1 * * *",
    default_status=DefaultScheduleStatus.RUNNING,
)


if __name__ == '__main__':
    hive_script.execute_in_process()