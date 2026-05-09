from dagster import job, op, ResourceDefinition
import subprocess
import os


@op
def run_after_loop():
    """Execute a shell command to display the current user."""
    result = subprocess.run(["bash", "-c", "echo `whoami`"], capture_output=True, text=True, check=True)
    print("Current user:", result.stdout.strip())


@op(required_resource_keys={"hive_client"})
def hive_script_task(context):
    """Execute Hive database operations: create DB, create table, insert data."""
    hql_query = """
    create database if not exists mydb;
    CREATE TABLE IF NOT EXISTS mydb.test_af(`test` int);
    insert into mydb.test_af values (2);
    """
    # Simulate Hive execution using a mock client since real Hive integration requires additional setup
    # In a real scenario, this would use a Hive resource (e.g., PyHive, impyla, or Spark Thrift)
    context.log.info("Executing Hive query: %s", hql_query)
    # Placeholder for actual Hive execution
    # context.resources.hive_client.execute(hql_query)


# Minimal stub for Hive resource (not functional without real client)
def mock_hive_client():
    class MockHiveClient:
        def execute(self, query):
            pass
    return MockHiveClient()


@job(
    resource_defs={
        "hive_client": ResourceDefinition.hardcoded_resource(mock_hive_client()),
    }
)
def hive_script():
    run_after_loop()
    hive_script_task()


if __name__ == "__main__":
    hive_script.execute_in_process()