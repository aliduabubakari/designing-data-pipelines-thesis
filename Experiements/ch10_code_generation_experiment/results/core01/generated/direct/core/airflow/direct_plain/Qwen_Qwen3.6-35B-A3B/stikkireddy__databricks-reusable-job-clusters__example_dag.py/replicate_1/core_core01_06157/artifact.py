from airflow import DAG
from airflow.operators.empty import EmptyOperator
from airflow.operators.branch import BranchPythonOperator
from airflow.providers.docker.operators.docker import DockerOperator
from datetime import datetime, timedelta

DEFAULT_ARGS = {
    "owner": "airflow",
    "start_date": datetime(2023, 6, 6),
    "retries": 1,
    "retry_delay": timedelta(minutes=5),
}

NOTEBOOK_PATH = "/Users/sri.tikkireddy@databricks.com/workflow-mirroring/helloworld"

def branch_func(**kwargs):
    """
    Determines the next execution path based on a condition.
    Returns the task_id of the next task to execute.
    """
    return "dummy_task_3"

with DAG(
    dag_id="test_dbx_aws_dag_reuse",
    default_args=DEFAULT_ARGS,
    schedule_interval=None,
    catchup=False,
    description="Databricks notebook execution workflow with cluster reuse and branching logic",
    tags=["databricks", "branching", "container_run"],
) as dag:

    start_task = EmptyOperator(task_id="start_task")

    spark_jar_task = DockerOperator(
        task_id="spark_jar_task",
        image="databricks/spark:latest",
        command=["/bin/bash", "-c", f'echo "Executing notebook: {NOTEBOOK_PATH}"'],
        env_vars={"NOTEBOOK_PATH": NOTEBOOK_PATH, "EXISTING_CLUSTER_ID": "existing_cluster_id"},
        network_mode="bridge",
        mounts=[{"target": "/mnt/data", "source": "/tmp/data", "type": "bind"}],
        retries=1,
        retry_delay=timedelta(minutes=5),
    )

    dummy_task_1 = EmptyOperator(task_id="dummy_task_1")

    branch_task = BranchPythonOperator(
        task_id="branch_task",
        python_callable=branch_func,
        retries=1,
        retry_delay=timedelta(minutes=5),
    )

    dummy_task_3 = EmptyOperator(task_id="dummy_task_3")

    spark_jar_task_2 = DockerOperator(
        task_id="spark_jar_task_2",
        image="databricks/spark:latest",
        command=["/bin/bash", "-c", f'echo "Executing notebook: {NOTEBOOK_PATH}"'],
        env_vars={"NOTEBOOK_PATH": NOTEBOOK_PATH, "EXISTING_CLUSTER_ID": "existing_cluster_id"},
        network_mode="bridge",
        mounts=[{"target": "/mnt/data", "source": "/tmp/data", "type": "bind"}],
        retries=1,
        retry_delay=timedelta(minutes=5),
    )

    dummy_task_2 = EmptyOperator(task_id="dummy_task_2")

    end_task = EmptyOperator(task_id="end_task")

    start_task >> spark_jar_task >> dummy_task_1 >> branch_task
    branch_task >> [dummy_task_3, spark_jar_task_2]
    spark_jar_task_2 >> dummy_task_2
    dummy_task_2 >> end_task
    dummy_task_3 >> end_task