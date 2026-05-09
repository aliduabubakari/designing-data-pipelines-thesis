from dagster import op, job, resource
import subprocess

@resource
def hive_resource(init_context):
    # Minimal stub for Hive connection resource
    class HiveConnection:
        def execute(self, query):
            # In a real implementation, this would connect to Hive and execute the query
            print(f"Executing Hive query: {query}")
            return {"status": "success"}
    return HiveConnection()

@op
def run_after_loop():
    """Execute shell command to display current user."""
    result = subprocess.run(["echo", "$(whoami)"], capture_output=True, text=True, shell=True)
    print(result.stdout.strip())
    return result.returncode

@op(required_resource_keys={'hive'})
def hive_script_task(context):
    """Execute Hive database operations."""
    query = """
    create database if not exists mydb;
    CREATE TABLE IF NOT EXISTS mydb.test_af(`test` int);
    insert into mydb.test_af values (2);
    """
    result = context.resources.hive.execute(query)
    return result

@job(resource_defs={'hive': hive_resource})
def hive_script():
    hive_script_task(run_after_loop())

if __name__ == '__main__':
    hive_script.execute_in_process()