from dagster import op, job, resource
import subprocess

@resource
def hive_resource(init_context):
    # Minimal stub for Hive connection resource
    return {"hive_conn": "hive_local"}

@op
def run_after_loop():
    subprocess.run("echo `whoami`", shell=True, check=True)

@op(required_resource_keys={"hive"})
def hive_script_task(context):
    hql_query = """
    create database if not exists mydb;
    CREATE TABLE IF NOT EXISTS mydb.test_af(`test` int);
    insert into mydb.test_af values (2);
    """
    # Minimal stub for SQL execution - replace with actual Hive client
    hive_conn = context.resources.hive["hive_conn"]
    print(f"Executing Hive query using connection: {hive_conn}")
    print(f"Query: {hql_query}")

@job(resource_defs={"hive": hive_resource})
def hive_script():
    hive_script_task(run_after_loop())

if __name__ == "__main__":
    hive_script.execute_in_process()