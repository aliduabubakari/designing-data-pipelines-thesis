import subprocess
from dagster import job, op, resource, schedule, OpExecutionContext

# --- Resources ---

class HiveClient:
    """Mock client for Hive database interactions."""
    def execute(self, query: str) -> None:
        # In a real environment, this would connect to HiveServer2 (e.g., using pyhive or impala)
        # Here we simulate the execution.
        print(f"[Hive Resource] Executing Query:\n{query.strip()}")

@resource
def hive_local(context):
    """Resource definition for Hive connection."""
    return HiveClient()

# --- Ops ---

@op
def run_after_loop(context: OpExecutionContext) -> str:
    """
    Execute a shell command to display the current user.
    Mechanism: shell_command
    """
    bash_command = "echo `whoami`"
    
    context.log.info(f"Executing shell command: {bash_command}")
    
    # Execute the shell command
    result = subprocess.run(
        bash_command, 
        shell=True, 
        capture_output=True, 
        text=True, 
        check=True
    )
    
    output = result.stdout.strip()
    context.log.info(f"Command output: {output}")
    
    return output

@op(required_resource_keys={"hive_local"})
def hive_script_task(context: OpExecutionContext, prev_step_output: str) -> str:
    """
    Execute Hive database operations including database creation, table creation, and data insertion.
    Mechanism: sql_query
    """
    # Define the HQL query based on step parameters
    hql_query = """
    create database if not exists mydb;
    CREATE TABLE IF NOT EXISTS mydb.test_af(`test` int);
    insert into mydb.test_af values (2);
    """
    
    context.log.info(f"Preceding step output: {prev_step_output}")
    context.log.info("Executing Hive script...")
    
    # Execute SQL via the resource
    context.resources.hive_local.execute(hql_query)
    
    # Return the output table identifier
    return "mydb.test_af"

# --- Job ---

@job(resource_defs={"hive_local": hive_local})
def hive_script():
    """
    Execute Hive database operations including database creation, table creation, and data insertion.
    Topology: Linear (run_after_loop -> hive_script_task)
    """
    # Explicit dependency: run_after_loop must complete before hive_script_task starts
    shell_output = run_after_loop()
    hive_script_task(shell_output)

# --- Schedule ---

@schedule(cron_schedule="00 1 * * *", job=hive_script, execution_timezone="UTC")
def hive_script_schedule(context):
    """Schedule definition running daily at 01:00 UTC."""
    return {}

# --- Main Execution ---

if __name__ == "__main__":
    hive_script.execute_in_process()