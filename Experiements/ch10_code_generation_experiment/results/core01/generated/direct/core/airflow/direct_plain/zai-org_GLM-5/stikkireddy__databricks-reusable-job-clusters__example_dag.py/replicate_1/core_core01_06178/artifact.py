"""
Databricks notebook execution workflow with cluster reuse and branching logic.
Pipeline ID: stikkireddy__databricks-reusable-job-clusters__example_dag.py
"""

from datetime import datetime, timedelta

from airflow import DAG
from airflow.operators.empty import EmptyOperator
from airflow.operators.python import BranchPythonOperator
from airflow.providers.databricks.operators.databricks import DatabricksSubmitRunOperator

default_args = {
    'owner': 'airflow',
    'depends_on_past': False,
    'email_on_failure': False,
    'email_on_retry': False,
    'retries': 1,
    'retry_delay': timedelta(minutes=5),
}


def branch_func(**kwargs):
    """
    Determine next execution path based on condition.
    Returns the task_id of the next task to execute.
    """
    # Placeholder branching logic - replace with actual condition
    # Example: check some condition and return appropriate task_id
    condition = True  # Replace with actual condition check

    if condition:
        return 'dummy_task_3'
    else:
        return 'spark_jar_task_2'


with DAG(
    dag_id='test_dbx_aws_dag_reuse',
    default_args=default_args,
    description='Databricks notebook execution workflow with cluster reuse and branching logic',
    schedule_interval=None,
    start_date=datetime(2023, 6, 6),
    catchup=False,
) as dag:

    start_task = EmptyOperator(task_id='start_task')

    spark_jar_task = DatabricksSubmitRunOperator(
        task_id='spark_jar_task',
        databricks_conn_id='databricks_default',
        existing_cluster_id='existing_cluster_id',  # Replace with actual cluster ID
        notebook_task={
            'notebook_path': '/Users/sri.tikkireddy@databricks.com/workflow-mirroring/helloworld',
        },
    )

    dummy_task_1 = EmptyOperator(task_id='dummy_task_1')

    branch_task = BranchPythonOperator(
        task_id='branch_task',
        python_callable=branch_func,
    )

    spark_jar_task_2 = DatabricksSubmitRunOperator(
        task_id='spark_jar_task_2',
        databricks_conn_id='databricks_default',
        existing_cluster_id='existing_cluster_id',  # Replace with actual cluster ID
        notebook_task={
            'notebook_path': '/Users/sri.tikkireddy@databricks.com/workflow-mirroring/helloworld',
        },
    )

    dummy_task_2 = EmptyOperator(task_id='dummy_task_2')
    dummy_task_3 = EmptyOperator(task_id='dummy_task_3')

    end_task = EmptyOperator(
        task_id='end_task',
        trigger_rule='none_failed_min_one_success',
    )

    # Define dependencies
    start_task >> spark_jar_task >> dummy_task_1 >> branch_task
    branch_task >> [dummy_task_3, spark_jar_task_2]
    spark_jar_task_2 >> dummy_task_2 >> end_task
    dummy_task_3 >> end_task