from prefect import flow, task
from prefect.tasks import shell, sql
import asyncio
from typing import Any

@task
def run_after_loop() -> str:
    """Execute shell command to display current user"""
    result = shell.ShellTask(
        name="whoami_task",
        command="echo `whoami`",
        return_all=True
    ).run()
    return result

@task
def hive_script_task() -> Any:
    """Execute Hive database operations"""
    # Note: In production, use proper Hive connection configuration
    # This assumes a pre-configured Hive connection is available
    result = sql.SQLExecute(
        name="hive_operations",
        query="""
            create database if not exists mydb; 
            CREATE TABLE IF NOT EXISTS mydb.test_af(`test` int); 
            insert into mydb.test_af values (2);
        """,
        database="hive_local"
    ).run()
    return result

@flow
def hive_script():
    """Main flow to execute Hive database operations"""
    # Execute shell command
    shell_result = run_after_loop.submit()
    
    # Execute Hive operations after shell command completes
    hive_result = hive_script_task.submit(wait_for=[shell_result])
    
    return {
        "shell_output": shell_result.result(),
        "hive_result": hive_result.result()
    }

if __name__ == "__main__":
    # Schedule: cron 00 1 * * * (runs daily at 1:00 AM)
    hive_script()