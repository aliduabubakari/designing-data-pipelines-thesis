from datetime import datetime, timedelta
from airflow import DAG
from airflow.operators.dummy import DummyOperator
from airflow.operators.python import BranchPythonOperator
from airflow.providers.docker.operators.docker import DockerOperator

default_args = {
    'owner': 'airflow',
    'depends_on_past': False,
    'start_date': datetime(2023, 6, 6),
    'retries': 1,
    'retry_delay': timedelta(minutes=5),
}

def branch_func():
    # Determine which path to take based on your condition
    # Return the task_id of the next task to execute
    # Example: return 'dummy_task_3' or 'spark_jar_task_2'
    # Replace with actual branching logic
    return 'dummy_task_3'

with DAG(
    'test_dbx_aws_dag_reuse',
    schedule_interval=None,
    catchup=False,
    default_args=default_args,
    start_date=datetime(2023, 6, 6),
    tags=['databricks', 'example'],
) as dag:

    start_task = DummyOperator(
        task_id='start_task',
    )

    spark_jar_task = DockerOperator(
        task_id='spark_jar_task',
        image='databricks/notebook-runner:latest',  # Replace with actual Databricks container image
        command='run-notebook',  # Replace with actual command to execute notebook
        environment={
            'DATABRICKS_HOST': '{{ conn.databricks_default.host }}',
            'DATABRICKS_TOKEN': '{{ conn.databricks_default.password }}',
            'EXISTING_CLUSTER_ID': 'existing_cluster_id',  # Replace with actual cluster ID or variable
            'NOTEBOOK_PATH': '/Users/sri.tikkireddy@databricks.com/workflow-mirroring/helloworld',
        },
        retries=1,
        retry_delay=timedelta(minutes=5),
        docker_url='unix://var/run/docker.sock',
        network_mode='bridge',
    )

    dummy_task_1 = DummyOperator(
        task_id='dummy_task_1',
    )

    branch_task = BranchPythonOperator(
        task_id='branch_task',
        python_callable=branch_func,
        retries=1,
        retry_delay=timedelta(minutes=5),
    )

    spark_jar_task_2 = DockerOperator(
        task_id='spark_jar_task_2',
        image='databricks/notebook-runner:latest',  # Replace with actual Databricks container image
        command='run-notebook',  # Replace with actual command to execute notebook
        environment={
            'DATABRICKS_HOST': '{{ conn.databricks_default.host }}',
            'DATABRICKS_TOKEN': '{{ conn.databricks_default.password }}',
            'EXISTING_CLUSTER_ID': 'existing_cluster_id',  # Replace with actual cluster ID or variable
            'NOTEBOOK_PATH': '/Users/sri.tikkireddy@databricks.com/workflow-mirroring/helloworld',
        },
        retries=1,
        retry_delay=timedelta(minutes=5),
        docker_url='unix://var/run/docker.sock',
        network_mode='bridge',
    )

    dummy_task_2 = DummyOperator(
        task_id='dummy_task_2',
    )

    dummy_task_3 = DummyOperator(
        task_id='dummy_task_3',
    )

    end_task = DummyOperator(
        task_id='end_task',
    )

    # Define dependencies
    start_task >> spark_jar_task >> dummy_task_1 >> branch_task
    branch_task >> [dummy_task_3, spark_jar_task_2]
    spark_jar_task_2 >> dummy_task_2 >> end_task