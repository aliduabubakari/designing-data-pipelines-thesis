from datetime import datetime, timedelta
from airflow import DAG
from airflow.operators.dummy import DummyOperator
from airflow.operators.python import BranchPythonOperator
from airflow.providers.docker.operators.docker import DockerOperator


def branch_func():
    # Example branching logic: always go to spark_jar_task_2 for demonstration.
    # In real use, this could check a condition (e.g., XCom, external state).
    return "spark_jar_task_2"


default_args = {
    "owner": "sri.tikkireddy@databricks.com",
    "retries": 1,
    "retry_delay": timedelta(minutes=5),
    "start_date": datetime(2023, 6, 6),
}

with DAG(
    dag_id="test_dbx_aws_dag_reuse",
    default_args=default_args,
    schedule_interval=None,
    catchup=False,
    description="Databricks notebook execution workflow with cluster reuse and branching logic",
) as dag:

    start_task = DummyOperator(task_id="start_task")

    spark_jar_task = DockerOperator(
        task_id="spark_jar_task",
        image="databricks-cli:latest",
        command=[
            "databricks",
            "notebook",
            "run",
            "--existing-cluster-id",
            "existing_cluster_id",
            "--notebook-path",
            "/Users/sri.tikkireddy@databricks.com/workflow-mirroring/helloworld",
        ],
        environment={
            # Assumes Databricks credentials are available via environment or mounted secrets
        },
        docker_url="unix://var/run/docker.sock",
        network_mode="bridge",
        mount_tmp_dir=False,
        auto_remove=True,
    )

    dummy_task_1 = DummyOperator(task_id="dummy_task_1")

    branch_task = BranchPythonOperator(
        task_id="branch_task",
        python_callable=branch_func,
    )

    spark_jar_task_2 = DockerOperator(
        task_id="spark_jar_task_2",
        image="databricks-cli:latest",
        command=[
            "databricks",
            "notebook",
            "run",
            "--existing-cluster-id",
            "existing_cluster_id",
            "--notebook-path",
            "/Users/sri.tikkireddy@databricks.com/workflow-mirroring/helloworld",
        ],
        environment={
            # Assumes Databricks credentials are available via environment or mounted secrets
        },
        docker_url="unix://var/run/docker.sock",
        network_mode="bridge",
        mount_tmp_dir=False,
        auto_remove=True,
    )

    dummy_task_2 = DummyOperator(task_id="dummy_task_2")
    dummy_task_3 = DummyOperator(task_id="dummy_task_3")
    end_task = DummyOperator(task_id="end_task")

    # Define task dependencies
    start_task >> spark_jar_task >> dummy_task_1 >> branch_task
    branch_task >> [dummy_task_3, spark_jar_task_2]
    spark_jar_task_2 >> dummy_task_2 >> end_task
    dummy_task_3 >> end_task