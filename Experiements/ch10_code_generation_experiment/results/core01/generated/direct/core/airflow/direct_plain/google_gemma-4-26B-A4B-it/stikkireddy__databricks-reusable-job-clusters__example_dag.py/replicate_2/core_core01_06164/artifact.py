from datetime import datetime, timedelta
from airflow import DAG
from airflow.operators.empty import EmptyOperator
from airflow.operators.python import BranchPythonOperator
from airflow.providers.databricks.operators.databricks import DatabricksRunNowOperator

# Note: Since the mechanism for spark_jar_task is 'container_run' but the context 
# specifies Databricks notebook execution with an existing cluster, 
# the DatabricksRunNowOperator is the standard Airflow way to trigger 
# a Databricks job/notebook on a specific cluster.

def branch_func(**kwargs):
    """
    Logic to determine the next execution path.
    In a real scenario, this would check XComs or external state.
    For this implementation, we default to the 'dummy_task_3' path.
    """
    # Example logic: return 'dummy_task_3' or 'spark_jar_task_2'
    # We will return 'dummy_task_3' to satisfy the topology.
    return 'dummy_task_3'

default_args = {
    'owner': 'airflow',
    'depends_on_past': False,
    'start_date': datetime(2023, 6, 6),
    'email_on_failure': False,
    'email_on_retry': False,
    'retries': 0,
}

with DAG(
    dag_id='test_dbx_aws_dag_reuse',
    default_args=default_args,
    description='Databricks notebook execution workflow with cluster reuse and branching logic',
    schedule_interval=None,
    catchup=False,
    tags=['databricks', 'example'],
) as dag:

    start_task = EmptyOperator(
        task_id='start_task'
    )

    # Mechanism: container_run (mapped to DatabricksRunNowOperator for Databricks context)
    spark_jar_task = DatabricksRunNowOperator(
        task_id='spark_jar_task',
        databricks_conn_id='databricks_default',
        job_id='existing_cluster_id',  # Using existing_cluster_id as job_id per description context
        notebook_params={
            'notebook_path': '/Users/sri.tikkireddy@databricks.com/workflow-mirroring/helloworld'
        },
        retries=1,
        retry_delay=timedelta(minutes=5)
    )

    dummy_task_1 = EmptyOperator(
        task_id='dummy_task_1'
    )

    branch_task = BranchPythonOperator(
        task_id='branch_task',
        python_callable=branch_func,
        retries=1,
        retry_delay=timedelta(minutes=5)
    )

    # Alternative path
    spark_jar_task_2 = DatabricksRunNowOperator(
        task_id='spark_jar_task_2',
        databricks_conn_id='databricks_default',
        job_id='existing_cluster_id',
        notebook_params={
            'notebook_path': '/Users/sri.tikkireddy@databricks.com/workflow-mirroring/helloworld'
        },
        retries=1,
        retry_delay=timedelta(minutes=5)
    )

    dummy_task_2 = EmptyOperator(
        task_id='dummy_task_2'
    )

    dummy_task_3 = EmptyOperator(
        task_id='dummy_task_3'
    )

    end_task = EmptyOperator(
        task_id='end_task',
        trigger_rule='none_failed_min_one_success'  # Ensures end_task runs after branching
    )

    # Dependencies
    start_task >> spark_jar_task >> dummy_task_1 >> branch_task
    
    # Branching paths
    branch_task >> dummy_task_3 >> end_task
    branch_task >> spark_jar_task_2 >> dummy_task_2 >> end_task