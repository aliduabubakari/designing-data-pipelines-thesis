from prefect import flow, task
import subprocess


@task
def run_after_loop() -> str:
    """
    Execute a shell command to display the current user.
    """
    bash_command = "echo `whoami`"
    result = subprocess.run(
        bash_command,
        shell=True,
        capture_output=True,
        text=True
    )
    if result.returncode != 0:
        raise RuntimeError(f"Shell command failed: {result.stderr}")
    return result.stdout.strip()


@task
def hive_script_task(hql_query: str) -> str:
    """
    Execute Hive database operations including database creation,
    table creation, and data insertion.

    Returns the output from the Hive query execution.
    """
    # Execute Hive query using hive CLI
    # In production, consider using pyhive or impala for better connection handling
    result = subprocess.run(
        ["hive", "-e", hql_query],
        capture_output=True,
        text=True
    )
    if result.returncode != 0:
        raise RuntimeError(f"Hive query failed: {result.stderr}")
    return result.stdout


@flow(name="hive_script")
def hive_script_flow():
    """
    Execute Hive database operations including database creation,
    table creation, and data insertion.

    Linear workflow:
    1. Run shell command to display current user
    2. Execute Hive database operations (creates table mydb.test_af)

    Schedule: Daily at 1:00 AM (cron: 00 1 * * *)
    """
    # Step 1: Execute shell command to display current user
    user_result = run_after_loop()

    # Step 2: Execute Hive operations (depends on step 1)
    hql_query = (
        "create database if not exists mydb; "
        "CREATE TABLE IF NOT EXISTS mydb.test_af(`test` int); "
        "insert into mydb.test_af values (2);"
    )
    hive_result = hive_script_task(hql_query, wait_for=[user_result])

    return hive_result


if __name__ == '__main__':
    # For deployment with cron schedule (00 1 * * * = daily at 1:00 AM):
    # from prefect.deployments import Deployment
    #
    # deployment = Deployment.build_from_flow(
    #     flow=hive_script_flow,
    #     name="hive-script-deployment",
    #     schedule=dict(cron="00 1 * * *")
    # )
    # deployment.apply()

    hive_script_flow()