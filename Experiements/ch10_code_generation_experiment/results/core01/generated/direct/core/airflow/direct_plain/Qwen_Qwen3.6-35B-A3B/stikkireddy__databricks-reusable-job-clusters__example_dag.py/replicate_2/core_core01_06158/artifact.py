from datetime import datetime, timedelta
from airflow import DAG
from airflow.operators.empty import EmptyOperator
from airflow.operators.python import BranchPythonOperator
from airflow.providers.docker.operators.docker import DockerOperator

def branch_func(**kwargs):
    # Placeholder branching logic; returns the next task ID to execute
    return 'dummy_task_3'

default_args = {
    'owner': 'airflow',
    'retries': 1,
    'retry_delay': timedelta(minutes=5),
}

with DAG(
    dag_id='test_dbx_aws_dag_reuse',
    schedule_interval=None,
    catchup=False,
    start_date=datetime(2023, 6, 6),
    default_args=default_args,
    tags=['databricks', 'branch_merge']
) as dag:

    start_task = EmptyOperator(task_id='start_task')

    spark_jar_task = DockerOperator(
        task_id='spark_jar_task',
        image='databricksdbx/standard:latest',
        command=['/bin/bash', '-c', 'echo "Executing notebook: $NOTEBOOK_PATH"'],
        env={'NOTEBOOK_PATH': '/Users/sri.tikkireddy@databricks.com/workflow-mirroring/helloworld'},
        container_name='spark_jar_task',
        network_name='airflow_default',
        retries=1,
        retry_delay=timedelta(minutes=5)
    )

    dummy_task_1 = EmptyOperator(task_id='dummy_task_1')

    branch_task = BranchPythonOperator(
        task_id='branch_task',
        python_callable=branch_func,
        retries=1,
        retry_delay=timedelta(minutes=5)
    )

    dummy_task_3 = EmptyOperator(task_id='dummy_task_3')

    spark_jar_task_2 = DockerOperator(
        task_id='spark_jar_task_2',
        image='databricksdbx/standard:latest',
        command=['/bin/bash', '-c', 'echo "Executing notebook: $NOTEBOOK_PATH"'],
        env={'NOTEBOOK_PATH': '/Users/sri.tikkireddy@databricks.com/workflow-mirroring/helloworld'},
        container_name='spark_jar_task_2',
        network_name='airflow_default',
        retries=1,
        retry_delay=timedelta(minutes=5)
    )

    dummy_task_2 = EmptyOperator(task_id='dummy_task_2')

    end_task = EmptyOperator(task_id='end_task')

    # Define dependencies
    start_task >> spark_jar_task >> dummy_task_1 >> branch_task
    branch_task >> dummy_task_3
    branch_task >> spark_jar_task_2 >> dummy_task_2
    dummy_task_2 >> end_task
    dummy_task_3 >> end_task