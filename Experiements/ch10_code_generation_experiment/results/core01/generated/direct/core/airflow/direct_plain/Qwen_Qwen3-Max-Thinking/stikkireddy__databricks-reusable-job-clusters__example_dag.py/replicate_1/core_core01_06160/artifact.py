from datetime import datetime, timedelta
from airflow import DAG
from airflow.operators.dummy import DummyOperator
from airflow.operators.python import BranchPythonOperator
from airflow.providers.docker.operators.docker import DockerOperator

# Define default arguments
default_args = {
    'owner': 'sri.tikkireddy@databricks.com',
    'depends_on_past': False,
    'email_on_failure': False,
    'email_on_retry': False,
    'retries': 1,
    'retry_delay': timedelta(minutes=5),
    'start_date': datetime(2023, 6, 6),
}

# Define the DAG
dag = DAG(
    'test_dbx_aws_dag_reuse',
    default_args=default_args,
    description='Databricks notebook execution workflow with cluster reuse and branching logic',
    schedule_interval=None,
    catchup=False,
    tags=['databricks', 'dbx'],
)

# Define the branch function
def branch_func(**context):
    # Example condition: always go to spark_jar_task_2 for demonstration
    # In real use, this could check XCom, external state, etc.
    return 'spark_jar_task_2'

# Define tasks
start_task = DummyOperator(
    task_id='start_task',
    dag=dag,
)

spark_jar_task = DockerOperator(
    task_id='spark_jar_task',
    image='databricks-cli:latest',  # Placeholder image; adjust as needed
    command=[
        'databricks', 'notebook', 'run',
        '--existing-cluster-id', 'existing_cluster_id',
        '--notebook-path', '/Users/sri.tikkireddy@databricks.com/workflow-mirroring/helloworld'
    ],
    docker_url='unix://var/run/docker.sock',
    network_mode='bridge',
    dag=dag,
)

dummy_task_1 = DummyOperator(
    task_id='dummy_task_1',
    dag=dag,
)

branch_task = BranchPythonOperator(
    task_id='branch_task',
    python_callable=branch_func,
    dag=dag,
)

spark_jar_task_2 = DockerOperator(
    task_id='spark_jar_task_2',
    image='databricks-cli:latest',  # Placeholder image; adjust as needed
    command=[
        'databricks', 'notebook', 'run',
        '--existing-cluster-id', 'existing_cluster_id',
        '--notebook-path', '/Users/sri.tikkireddy@databricks.com/workflow-mirroring/helloworld'
    ],
    docker_url='unix://var/run/docker.sock',
    network_mode='bridge',
    dag=dag,
)

dummy_task_2 = DummyOperator(
    task_id='dummy_task_2',
    dag=dag,
)

dummy_task_3 = DummyOperator(
    task_id='dummy_task_3',
    dag=dag,
)

end_task = DummyOperator(
    task_id='end_task',
    dag=dag,
)

# Set task dependencies
start_task >> spark_jar_task >> dummy_task_1 >> branch_task
branch_task >> [dummy_task_3, spark_jar_task_2]
spark_jar_task_2 >> dummy_task_2 >> end_task
dummy_task_3 >> end_task