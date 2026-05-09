from datetime import datetime, timedelta
from airflow import DAG
from airflow.operators.dummy import DummyOperator
from airflow.operators.python import BranchPythonOperator
from airflow.providers.docker.operators.docker import DockerOperator

default_args = {
    'owner': 'sri.tikkireddy@databricks.com',
    'depends_on_past': False,
    'email_on_failure': False,
    'email_on_retry': False,
    'retries': 1,
    'retry_delay': timedelta(minutes=5),
    'start_date': datetime(2023, 6, 6),
}

def branch_func(**context):
    # Example branching logic: alternate path based on execution date parity
    # In real use, this could check XCom, external state, etc.
    if context['execution_date'].day % 2 == 0:
        return 'dummy_task_3'
    else:
        return 'spark_jar_task_2'

with DAG(
    'test_dbx_aws_dag_reuse',
    default_args=default_args,
    description='Databricks notebook execution workflow with cluster reuse and branching logic',
    schedule_interval=None,
    catchup=False,
    tags=['databricks', 'reusable_cluster'],
) as dag:

    start_task = DummyOperator(task_id='start_task')

    spark_jar_task = DockerOperator(
        task_id='spark_jar_task',
        image='databricks-cli:latest',
        command=[
            'databricks', 'notebook', 'run',
            '--cluster-id', 'existing_cluster_id',
            '--notebook-path', '/Users/sri.tikkireddy@databricks.com/workflow-mirroring/helloworld'
        ],
        docker_url='unix://var/run/docker.sock',
        network_mode='bridge',
        auto_remove=True,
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
        image='databricks-cli:latest',
        command=[
            'databricks', 'notebook', 'run',
            '--cluster-id', 'existing_cluster_id',
            '--notebook-path', '/Users/sri.tikkireddy@databricks.com/workflow-mirroring/helloworld'
        ],
        docker_url='unix://var/run/docker.sock',
        network_mode='bridge',
        auto_remove=True,
        retries=1,
        retry_delay=timedelta(minutes=5),
    )

    dummy_task_2 = DummyOperator(task_id='dummy_task_2')
    dummy_task_3 = DummyOperator(task_id='dummy_task_3')
    end_task = DummyOperator(task_id='end_task')

    # Define dependencies
    start_task >> spark_jar_task >> dummy_task_1 >> branch_task
    branch_task >> [dummy_task_3, spark_jar_task_2]
    spark_jar_task_2 >> dummy_task_2 >> end_task
    dummy_task_3 >> end_task