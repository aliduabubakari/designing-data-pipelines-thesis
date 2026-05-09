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
    # Logic can be replaced with actual business conditions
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
    default_args=default_args,
    description='test_dbx_aws_dag_reuse: Databricks notebook execution workflow with cluster reuse and branching logic',
    schedule_interval=None,
    start_date=datetime(2023, 6, 6),
    catchup=False,
    tags=['databricks', 'branch_merge'],
) as dag:

    start_task = EmptyOperator(
        task_id='start_task'
    )

    # Mechanism: container_run mapped to DockerOperator
    # Note: In a real Databricks scenario, one might use DatabricksRunNowOperator, 
    # but per constraints, container_run must use DockerOperator.
    spark_jar_task = DockerOperator(
        task_id='spark_jar_task',
        image='databricks-notebook-runner:latest',  # Placeholder image
        command=f'run-notebook --cluster-id existing_cluster_id --path /Users/sri.tikkireddy@databricks.com/workflow-mirroring/helloworld',
        auto_remove=True,
        network_mode='bridge',
        # Environment variables can be added here if needed
        environment={
            'EXISTING_CLUSTER_ID': 'existing_cluster_id',
            'NOTEBOOK_PATH': '/Users/sri.tikkireddy@databricks.com/workflow-mirroring/helloworld'
        }
    )

    dummy_task_1 = EmptyOperator(
        task_id='dummy_task_1'
    )

    branch_task = BranchPythonOperator(
        task_id='branch_task',
        python_callable=branch_func
    )

    # Mechanism: container_run mapped to DockerOperator
    spark_jar_task_2 = DockerOperator(
        task_id='spark_jar_task_2',
        image='databricks-notebook-runner:latest',  # Placeholder image
        command=f'run-notebook --cluster-id existing_cluster_id --path /Users/sri.tikkireddy@databricks.com/workflow-mirroring/helloworld',
        auto_remove=True,
        network_mode='bridge',
        environment={
            'EXISTING_CLUSTER_ID': 'existing_cluster_id',
            'NOTEBOOK_PATH': '/Users/sri.tikkireddy@databricks.com/workflow-mirroring/helloworld'
        }
    )

    dummy_task_2 = EmptyOperator(
        task_id='dummy_task_2'
    )

    dummy_task_3 = EmptyOperator(
        task_id='dummy_task_3'
    )

    end_task = EmptyOperator(
        task_id='end_task',
        trigger_rule='none_failed_min_one_success'  # Ensure it runs regardless of which branch was taken
    )

    # Define Dependencies
    start_task >> spark_jar_task >> dummy_task_1 >> branch_task
    branch_task >> [spark_jar_task_2, dummy_task_3]
    spark_jar_task_2 >> dummy_task_2 >> end_task
    dummy_task_3 >> end_task