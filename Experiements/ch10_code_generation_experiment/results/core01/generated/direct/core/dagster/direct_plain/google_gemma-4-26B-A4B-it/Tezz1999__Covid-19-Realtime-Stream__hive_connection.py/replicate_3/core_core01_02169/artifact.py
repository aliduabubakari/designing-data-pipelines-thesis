import subprocess
from dagster import op, job, ScheduleDefinition, Definitions, ResourceDefinition, Config

class ShellConfig(Config):
    bash_command: str

class HiveConfig(Config):
    hql_query: str

@op
def run_after_loop(config: ShellConfig) -> str:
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
def hive_script_task(config: HiveConfig) -> str:
    """
    Execute Hive database operations including database creation, table creation, and data insertion.
    Mechanism: sql_query
    """
    # In a real production environment, this would use a Dagster Resource 
    # (e.g., a Hive connection pool) to execute the query.
    # For this implementation, we simulate the execution of the HQL.
    query = config.hql_query
    print(f"Executing Hive Query: {query}")
    
    # Simulation of successful execution
    return "Table mydb.test_af created and populated."

@job
def hive_script_job():
    """
    Pipeline: Tezz1999__Covid-19-Realtime-Stream__hive_connection.py
    Purpose: Execute Hive database operations.
    """
    # Step 1: run_after_loop
    user_info = run_after_loop(
        config=ShellConfig(bash_command="echo `whoami`")
    )
    
    # Step 2: hive_script_task (runs after run_after_loop)
    hive_script_task(
        config=HiveConfig(
            hql_query="create database if not exists mydb; CREATE TABLE IF NOT EXISTS mydb.test_af(`test` int); insert into mydb.test_af values (2);"
        )
    )

# Define the cron schedule: 00 1 * * *
hive_schedule = ScheduleDefinition(
    name="hive_script_schedule",
    target=hive_script_job,
    cron_schedule="0 1 * * *"
)

defs = Definitions(
    jobs=[hive_script_job],
    schedules=[hive_schedule]
)

if __name__ == "__main__":
    # For local execution
    hive_script_job.execute_in_process()