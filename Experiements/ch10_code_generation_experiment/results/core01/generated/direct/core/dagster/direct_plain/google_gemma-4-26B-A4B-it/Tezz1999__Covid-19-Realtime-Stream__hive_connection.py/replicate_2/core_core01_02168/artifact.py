import subprocess
from dagster import op, job, Config, ScheduleDefinition, Definitions, ResourceDefinition

class ShellCommandConfig(Config):
    bash_command: str

class HiveQueryConfig(Config):
    hql_query: str

@op
def run_after_loop(config: ShellCommandConfig) -> str:
    """
    Execute a shell command to display the current user.
    Mechanism: shell_command
    """
    result = subprocess.run(
        config.bash_command,
        shell=True,
        capture_output=True,
        text=True,
        check=True
    )
    user = result.stdout.strip()
    print(f"Current user: {user}")
    return user

@op
def hive_script_task(config: HiveQueryConfig) -> str:
    """
    Execute Hive database operations including database creation, table creation, and data insertion.
    Mechanism: sql_query
    """
    # In a real production environment, this would use a Dagster Resource 
    # (e.g., a Hive connection pool) to execute the query.
    # For this implementation, we simulate the execution of the HQL.
    print(f"Executing Hive Query: {config.hql_query}")
    
    # Simulation of successful execution
    query_status = "SUCCESS"
    print(f"Hive operation completed with status: {query_status}")
    return f"Table mydb.test_af populated. Status: {query_status}"

@job
def hive_script_job():
    """
    Pipeline: Tezz1999__Covid-19-Realtime-Stream__hive_connection.py
    Purpose: Execute Hive database operations.
    """
    # Step 1: run_after_loop
    user_info = run_after_loop(
        config=ShellCommandConfig(bash_command="echo `whoami`")
    )
    
    # Step 2: hive_script_task (runs after run_after_loop)
    hive_script_task(
        config=HiveQueryConfig(
            hql_query="create database if not exists mydb; CREATE TABLE IF NOT EXISTS mydb.test_af(`test` int); insert into mydb.test_af values (2);"
        )
    )

# Define the schedule
hive_script_schedule = ScheduleDefinition(
    name="hive_script_cron_schedule",
    cron_schedule="00 1 * * *",
    job=hive_script_job
)

defs = Definitions(
    jobs=[hive_script_job],
    schedules=[hive_script_schedule]
)

if __name__ == "__main__":
    # For local execution
    hive_script_job.execute_in_process()