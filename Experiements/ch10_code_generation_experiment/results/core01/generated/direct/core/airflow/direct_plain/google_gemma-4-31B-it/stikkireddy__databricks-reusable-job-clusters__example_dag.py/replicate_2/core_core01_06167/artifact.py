from datetime import datetime, timedelta
import random

from airflow import DAG
from airflow.operators.empty import EmptyOperator
from airflow.operators.python import BranchPythonOperator
from airflow.providers.docker.operators.docker import DockerOperator

# Default arguments for the DAG
default_args = {
    'owner': 'airflow',
    'depends_on_past': False,
    'email_on_failure': False,
    'email_on_retry': False,
    'retries': 1,
    'retry_delay': timedelta(minutes=5),
}

def branch_func():
    """
    Branching logic to determine the next execution path.
    Returns the task_id of the next task to execute.
    """
    # Logic to determine path; using random for demonstration as specific condition wasn't provided
    return 'spark_jar_task_2' if random.choice([True, False]) else 'dummy_task_3'

with DAG(
    dag_id='stikkireddy__databricks-reusable-job-clusters__example_dag',
    name='test_dbx_aws_dag_reuse',
    schedule_interval=None,
    start_date=datetime(2023, 6, 6),
    catchup=False,
    default_args=default_args,
    tags=['databricks', 'batch', 'branch_merge'],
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
        command='run-notebook --path /Users/sri.tikkireddy@databricks.com/workflow-mirroring/helloworld --cluster existing_cluster_id',
        environment={
            'EXISTING_CLUSTER_ID': 'existing_cluster_id',
            'NOTEBOOK_PATH': '/Users/sri.tikkireddy@databricks.com/workflow-mirroring/helloworld'
        },
        auto_remove=True,
        # Overriding retries specifically for this task as per pipeline description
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

    # Alternative path 1
    dummy_task_3 = EmptyOperator(
        task_id='dummy_task_3'
    )

    # Alternative path 2
    spark_jar_task_2 = DockerOperator(
        task_id='spark_jar_task_2',
        image='databricks-notebook-runner:latest',
        command='run-notebook --path /Users/sri.tikkireddy@databricks.com/workflow-mirroring/helloworld --cluster existing_cluster_id',
        environment={
            'EXISTING_CLUSTER_ID': 'existing_cluster_id',
            'NOTEBOOK_PATH': '/Users/sri.tikkireddy@databricks.com/workflow-mirroring/helloworld'
        },
        auto_remove=True,
        retries=1,
        retry_delay=timedelta(minutes=5),
    )

    dummy_task_2 = EmptyOperator(
        task_id='dummy_task_2'
    )

    end_task = EmptyOperator(
        task_id='end_task',
        trigger_rule='none_failed_min_one_success'  # Ensure it runs regardless of which branch was taken
    )

    # Define Dependencies
    start_task >> spark_jar_task >> dummy_task_1 >> branch_task
    branch_task >> [dummy_task_3, spark_jar_task_2]
    spark_jar_task_2 >> dummy_task_2 >> end_task
    dummy_task_3 >> end_task