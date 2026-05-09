from datetime import datetime, timedelta
from airflow import DAG
from airflow.operators.empty import DummyOperator
from airflow.operators.branch import BranchPythonOperator
from airflow.providers.docker.operators.docker import DockerOperator


def branch_func(**kwargs):
    # Determine execution path based on business logic or external state
    # Returns the task_id of the next task to execute
    return 'dummy_task_3'


with DAG(
    dag_id='test_dbx_aws_dag_reuse',
    schedule_interval=None,
    catchup=False,
    default_args={
        'start_date': datetime(2023, 6, 6),
        'retries': 1,
        'retry_delay': timedelta(minutes=5),
    },
    description='Databricks notebook execution workflow with cluster reuse and branching logic',
    tags=['databricks', 'branching', 'container_run'],
) as dag:

    start_task = DummyOperator(task_id='start_task')

    spark_jar_task = DockerOperator(
        task_id='spark_jar_task',
        image='databricks/spark:latest',
        command=[
            'python', 'run_notebook.py',
            '--notebook-path', '/Users/sri.tikkireddy@databricks.com/workflow-mirroring/helloworld',
            '--cluster-id', 'existing_cluster_id'
        ],
        environment={
            'NOTEBOOK_PATH': '/Users/sri.tikkireddy@databricks.com/workflow-mirroring/helloworld',
            'EXISTING_CLUSTER_ID': 'existing_cluster_id'
        },
        network_mode='bridge',
        retries=1,
        retry_delay=timedelta(minutes=5),
    )

    dummy_task_1 = DummyOperator(task_id='dummy_task_1')

    branch_task = BranchPythonOperator(
        task_id='branch_task',
        python_callable=branch_func,
        retries=1,
        retry_delay=timedelta(minutes=5),
    )

    spark_jar_task_2 = DockerOperator(
        task_id='spark_jar_task_2',
        image='databricks/spark:latest',
        command=[
            'python', 'run_notebook.py',
            '--notebook-path', '/Users/sri.tikkireddy@databricks.com/workflow-mirroring/helloworld',
            '--cluster-id', 'existing_cluster_id'
        ],
        environment={
            'NOTEBOOK_PATH': '/Users/sri.tikkireddy@databricks.com/workflow-mirroring/helloworld',
            'EXISTING_CLUSTER_ID': 'existing_cluster_id'
        },
        network_mode='bridge',
        retries=1,
        retry_delay=timedelta(minutes=5),
    )

    dummy_task_2 = DummyOperator(task_id='dummy_task_2')
    dummy_task_3 = DummyOperator(task_id='dummy_task_3')
    end_task = DummyOperator(task_id='end_task')

    start_task >> spark_jar_task >> dummy_task_1 >> branch_task
    branch_task >> [dummy_task_3, spark_jar_task_2]
    dummy_task_3 >> end_task
    spark_jar_task_2 >> dummy_task_2 >> end_task