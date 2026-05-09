"""
Pipeline: hive_script
Purpose: Execute Hive database operations including database creation, table creation, and data insertion
Schedule: Daily at 1:00 AM (cron: 00 1 * * *)
"""

import subprocess
import tempfile
import os
from typing import Optional

from prefect import flow, task


@task(name="run_after_loop")
def run_shell_command(bash_command: str) -> str:
    """
    Execute a shell command and return the output.
    
    Args:
        bash_command: The shell command to execute
        
    Returns:
        The stdout output from the command
    """
    result = subprocess.run(
        bash_command,
        shell=True,
        capture_output=True,
        text=True,
        check=True
    )
    output = result.stdout.strip()
    print(f"Shell command output: {output}")
    return output


@task(name="hive_script_task")
def execute_hive_query(
    hql_query: str,
    hive_host: str = "hive_local",
    hive_port: int = 10000,
    database: str = "default"
) -> str:
    """
    Execute Hive SQL queries against a Hive database.
    
    Args:
        hql_query: The HQL query string to execute
        hive_host: Hive server host
        hive_port: Hive server port
        database: Database name to connect to
        
    Returns:
        Status message indicating query execution result
    """
    # Write query to temp file for hive -f option
    with tempfile.NamedTemporaryFile(mode='w', suffix='.hql', delete=False) as f:
        f.write(hql_query)
        temp_file = f.name
    
    try:
        # Execute using hive CLI
        # In production, consider using pyhive or impala library for direct connection
        hive_command = f"hive -f {temp_file}"
        result = subprocess.run(
            hive_command,
            shell=True,
            capture_output=True,
            text=True,
            check=True
        )
        output = result.stdout.strip()
        print(f"Hive query executed successfully")
        return f"Query executed successfully. Output: {output}"
    except subprocess.CalledProcessError as e:
        print(f"Hive query failed: {e.stderr}")
        raise
    finally:
        # Clean up temp file
        if os.path.exists(temp_file):
            os.remove(temp_file)


@flow(name="hive_script")
def hive_script_flow() -> dict:
    """
    Execute Hive database operations workflow.
    
    This flow performs:
    1. Shell command execution to display current user
    2. Hive database operations (create database, create table, insert data)
    
    Returns:
        Dictionary containing results from each step
    """
    # Step 1: Execute shell command to display current user
    shell_result = run_shell_command(
        bash_command="echo `whoami`"
    )
    
    # Step 2: Execute Hive operations (depends on step 1 - linear flow)
    # Create database, table, and insert data
    hql_query = (
        "create database if not exists mydb; "
        "CREATE TABLE IF NOT EXISTS mydb.test_af(`test` int); "
        "insert into mydb.test_af values (2);"
    )
    
    hive_result = execute_hive_query(
        hql_query=hql_query,
        hive_host="hive_local",
        database="default"
    )
    
    return {
        "shell_output": shell_result,
        "hive_output": hive_result,
        "table_created": "mydb.test_af"
    }


if __name__ == "__main__":
    # For deployment with scheduling (cron: 00 1 * * * - daily at 1:00 AM):
    # 
    # from prefect.deployments import Deployment
    # 
    # deployment = Deployment.build_from_flow(
    #     flow=hive_script_flow,
    #     name="hive-script-deployment",
    #     schedule={"cron": "00 1 * * *"},
    #     work_queue_name="default"
    # )
    # deployment.apply()
    
    result = hive_script_flow()
    print(f"Flow completed with results: {result}")