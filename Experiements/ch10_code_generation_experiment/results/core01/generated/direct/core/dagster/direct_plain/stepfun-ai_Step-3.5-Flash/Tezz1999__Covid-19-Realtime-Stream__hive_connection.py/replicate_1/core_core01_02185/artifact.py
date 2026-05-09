import dagster
from dagster import op, job, resource, Nothing
import subprocess
from pyhive import hive

@resource(config_schema={"host": str, "port": int})
def hive_resource(context):
    host = context.resource_config.get("host", "localhost")
    port = context.resource_config.get("port", 10000)
    connection = hive.Connection(host=host, port=port)
    yield connection
    connection.close()

@op
def run_after_loop() -> Nothing:
    """Execute shell command to display current user."""
    result = subprocess.run(
        ["bash", "-c", "echo `whoami`"],
        capture_output=True,
        text=True
    )
    print(result.stdout)

@op(required_resource_keys={"hive"})
def hive_script_task(context, _: Nothing):
    """Execute Hive database operations: create database, table, and insert data."""
    hql_query = (
        "create database if not exists mydb; "
        "CREATE TABLE IF NOT EXISTS mydb.test_af(`test` int); "
        "insert into mydb.test_af values (2);"
    )
    connection = context.resources.hive
    statements = [stmt.strip() for stmt in hql_query.split(";") if stmt.strip()]
    cursor = connection.cursor()
    try:
        for stmt in statements:
            context.log.info(f"Executing HQL: {stmt}")
            cursor.execute(stmt)
    finally:
        cursor.close()

@job(resource_defs={"hive": hive_resource})
def hive_script_job():
    run_after_loop() >> hive_script_task()

if __name__ == "__main__":
    hive_script_job.execute_in_process(
        run_config={
            "resources": {
                "hive": {
                    "config": {
                        "host": "localhost",
                        "port": 10000
                    }
                }
            }
        }
    )