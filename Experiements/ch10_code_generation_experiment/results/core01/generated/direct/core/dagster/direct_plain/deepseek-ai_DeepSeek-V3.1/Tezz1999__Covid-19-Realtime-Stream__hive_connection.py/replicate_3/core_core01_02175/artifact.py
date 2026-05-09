import os
from dagster import op, job, resource
from dagster_shell import execute_shell_command
from sqlalchemy import create_engine

@resource
def hive_resource(context):
    # Minimal Hive connection resource stub
    # In practice, this would use proper Hive connection parameters
    hive_connection_string = os.getenv('HIVE_CONNECTION_STRING', 'hive://localhost:10000/default')
    return create_engine(hive_connection_string)

@op(required_resource_keys={'hive'})
def hive_script_task(context):
    """Execute Hive database operations including database creation, table creation, and data insertion"""
    queries = [
        "create database if not exists mydb",
        "CREATE TABLE IF NOT EXISTS mydb.test_af(`test` int)",
        "insert into mydb.test_af values (2)"
    ]
    
    for query in queries:
        context.resources.hive.execute(query)
    
    context.log.info("Hive operations completed successfully")
    return "mydb.test_af"

@op
def run_after_loop():
    """Execute a shell command to display the current user"""
    result = execute_shell_command('echo `whoami`')
    return result

@job(resource_defs={'hive': hive_resource})
def hive_script():
    hive_script_task(run_after_loop())

if __name__ == '__main__':
    hive_script.execute_in_process()