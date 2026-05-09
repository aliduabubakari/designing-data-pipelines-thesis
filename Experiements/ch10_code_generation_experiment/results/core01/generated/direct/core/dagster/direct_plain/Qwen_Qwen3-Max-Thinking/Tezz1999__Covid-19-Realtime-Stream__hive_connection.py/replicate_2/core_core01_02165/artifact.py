from dagster import job, op, Config, resource
import subprocess
import os


class ShellCommandConfig(Config):
    bash_command: str


@op
def run_after_loop(config: ShellCommandConfig):
    """Execute a shell command to display the current user."""
    result = subprocess.run(
        config.bash_command,
        shell=True,
        capture_output=True,
        text=True,
        check=True,
    )
    return result.stdout.strip()


class HiveQueryConfig(Config):
    hql_query: str


# Minimal stub for Hive resource (in practice, you'd use a real Hive client)
@resource
def hive_resource(_):
    # In a real implementation, this would return a Hive connection
    # For now, we simulate execution via subprocess if `hive` CLI is available
    return None


@op
def hive_script_task(config: HiveQueryConfig):
    """Execute Hive database operations: create DB, table, and insert data."""
    # Simulate Hive execution using subprocess if hive CLI is present
    # Otherwise, this would use a proper Hive client via hive_resource
    hql = config.hql_query
    # Write query to a temp file for hive CLI (if used)
    query_file = "/tmp/dagster_hive_query.hql"
    with open(query_file, "w") as f:
        f.write(hql)
    try:
        # Attempt to run via hive CLI if available
        if os.system("which hive > /dev/null 2>&1") == 0:
            subprocess.run(
                ["hive", "-f", query_file],
                check=True,
            )
        else:
            # Fallback: just log the query (since we can't connect to real Hive here)
            print(f"Would execute Hive query: {hql}")
    finally:
        if os.path.exists(query_file):
            os.remove(query_file)


@job
def hive_script():
    user = run_after_loop(
        config=ShellCommandConfig(bash_command="echo `whoami`")
    )
    hive_script_task(
        config=HiveQueryConfig(
            hql_query="create database if not exists mydb; CREATE TABLE IF NOT EXISTS mydb.test_af(`test` int); insert into mydb.test_af values (2);"
        )
    )


if __name__ == "__main__":
    hive_script.execute_in_process()