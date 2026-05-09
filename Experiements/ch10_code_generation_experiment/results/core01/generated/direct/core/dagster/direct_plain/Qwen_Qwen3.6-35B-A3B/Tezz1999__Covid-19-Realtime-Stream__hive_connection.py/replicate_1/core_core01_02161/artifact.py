import subprocess
from dagster import op, job, resource, In, Out

class MockHiveConnection:
    """Minimal mock for Hive database connection to ensure local execution."""
    def execute(self, query):
        print(f"[Hive] Executing query: {query}")

@resource
def hive_resource(init_context):
    """Minimal stub for Hive database connection resource."""
    return {"connection": MockHiveConnection()}

@op(out={"user_info": Out()})
def run_after_loop(context):
    """Execute a shell command to display the current user."""
    result = subprocess.run("echo `whoami`", shell=True, capture_output=True, text=True, check=True)
    user = result.stdout.strip()
    context.log.info(f"Current user: {user}")
    return user

@op(ins={"user": In()}, out={"table": Out()})
def hive_script_task(context, user):
    """Execute Hive database operations including database creation, table creation, and data insertion."""
    query = "create database if not exists mydb; CREATE TABLE IF NOT EXISTS mydb.test_af(`test` int); insert into mydb.test_af values (2);"
    context.log.info(f"Executing Hive query for user {user}: {query}")

    # Execute SQL against database connection/resource
    conn = context.resources.hive["connection"]
    conn.execute(query)

    return "mydb.test_af"

@job(
    resource_defs={"hive": hive_resource},
    name="hive_script"
)
def hive_pipeline():
    user_info = run_after_loop()
    hive_script_task(user_info)

if __name__ == "__main__":
    hive_pipeline.execute_in_process()