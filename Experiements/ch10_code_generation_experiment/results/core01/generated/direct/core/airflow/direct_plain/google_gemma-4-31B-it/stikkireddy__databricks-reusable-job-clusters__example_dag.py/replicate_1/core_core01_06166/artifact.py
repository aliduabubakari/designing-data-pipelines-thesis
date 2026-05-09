from datetime import datetime, timedelta
import random

from airflow import DAG
from airflow.operators.empty import EmptyOperator
from airflow.operators.python import BranchPythonOperator
from airflow.providers.docker.operators.docker import DockerOperator

def branch_func():
    """
    Branching logic to determine the next execution path.
    Returns the task_id of the next task to execute.
    """
    # Logic can be replaced with actual business condition
    return random.choice(['spark_jar_task_2', 'dummy_task_3'])

default_args = {
    'owner': 'airflow',
    'depends_on_past': False,
    'email_on_failure': False,
    'email_on_retry': False,
    'retries': 1,
    'retry_delay': timedelta(minutes=5),
}

with DAG(
    dag_id='stikkireddy__databricks-reusable-job-clusters__example_dag',
    name='test_dbx_aws_dag_reuse',
    schedule_interval=None,
    start_date=datetime(2023, 6, 6),
    catchup=False,
    default_args=default_args,
    tags=['databricks', 'branch_merge'],
) as dag:

    start_task = EmptyOperator(
        task_id='start_task'
    )

    # Mechanism: container_run mapped to DockerOperator
    # Note: In a real scenario, the image would be a Databricks CLI wrapper or a custom runner
    spark_jar_task = DockerOperator(
        task_id='spark_jar_task',
        image='databricks-notebook-runner:latest',
        command=f'run-notebook --notebook-path /Users/sri.tikkireddy@databricks.com/workflow-mirroring/helloworld --cluster-id existing_cluster_id',
        auto_remove=True,
        network_mode='bridge',
        retries=1,
        retry_delay=timedelta(minutes=5),
    )

    dummy_task_1 = EmptyOperator(
        task_id='dummy_task_1'
    )

    branch_task = BranchPythonOperator(
        task_id='branch_task',
        python_callable=branch_func,
        retries=1,
        retry_delay=timedelta(minutes=5),
    )

    # Mechanism: container_run mapped to DockerOperator
    spark_jar_task_2 = DockerOperator(
        task_id='spark_jar_task_2',
        image='databricks-notebook-runner:latest',
        command=f'run-notebook --notebook-path /Users/sri.tikkireddy@databricks.com/workflow-mirroring/helloworld --cluster-id existing_cluster_id',
        auto_remove=True,
        network_mode='bridge',
        retries=1,
        retry_delay=timedelta(minutes=5),
    )

    dummy_task_2 = EmptyOperator(
        task_id='dummy_task_2'
    )

    dummy_task_3 = EmptyOperator(
        task_id='dummy_task_3'
    )

    end_task = EmptyOperator(
        task_id='end_task',
        trigger_rule='none_failed_min_one_success'
    )

    # Topology: start_task -> spark_jar_task -> dummy_task_1 -> branch_task
    start_task >> spark_jar_task >> dummy_task_1 >> branch_task

    # Branching: branch_task -> [dummy_task_3, spark_jar_task_2]
    branch_task >> [dummy_task_3, spark_jar_task_2]

    # Path 1: spark_jar_task_2 -> dummy_task_2 -> end_task
    spark_jar_task_2 >> dummy_task_2 >> end_task

    # Path 2: dummy_task_3 -> end_task
    dummy_task_3 >> end_task