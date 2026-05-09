"""
Databricks notebook execution workflow with cluster reuse and branching logic.
Pipeline ID: stikkireddy__databricks-reusable-job-clusters__example_dag.py
"""

from datetime import datetime, timedelta

from airflow import DAG
from airflow.operators.empty import EmptyOperator
from airflow.operators.python import BranchPythonOperator
from airflow.providers.databricks.operators.databricks import DatabricksSubmitRunOperator

# Default arguments for all tasks
default_args = {
    'owner': 'airflow',
    'depends_on_past': False,
    'email_on_failure': False,
    'email_on_retry': False,
    'retries': 1,
    'retry_delay': timedelta(minutes=5),
}

# Configuration constants
NOTEBOOK_PATH = '/Users/sri.tikkireddy@databricks.com/workflow-mirroring/helloworld'
EXISTING_CLUSTER_ID = 'existing_cluster_id'  # Replace with actual cluster ID
DATABRICKS_CONN_ID = 'databricks_default'


def branch_func(**kwargs):
    """
    Determine next execution path based on condition.
    Returns the task_id of the next task to execute.

    In production, this would contain actual branching logic based on
    upstream task results, parameters, or external conditions.
    """
    # Placeholder branching logic
    # Return 'dummy_task_3' for one path, 'spark_jar_task_2' for another
    params = kwargs.get('params', {})
    branch_path = params.get('branch_path', 'dummy_task_3')
    return branch_path


with DAG(
    dag_id='test_dbx_aws_dag_reuse',
    default_args=default_args,
    description='Databricks notebook execution workflow with cluster reuse and branching logic',
    schedule_interval=None,
    start_date=datetime(2023, 6, 6),
    catchup=False,
) as dag:

    # Start workflow
    start_task = EmptyOperator(task_id='start_task')

    # Execute Databricks notebook
    spark_jar_task = DatabricksSubmitRunOperator(
        task_id='spark_jar_task',
        databricks_conn_id=DATABRICKS_CONN_ID,
        existing_cluster_id=EXISTING_CLUSTER_ID,
        notebook_task={
            'notebook_path': NOTEBOOK_PATH,
        },
    )

    # Intermediate step
    dummy_task_1 = EmptyOperator(task_id='dummy_task_1')

    # Branch decision
    branch_task = BranchPythonOperator(
        task_id='branch_task',
        python_callable=branch_func,
    )

    # Execute Databricks notebook (alternative path)
    spark_jar_task_2 = DatabricksSubmitRunOperator(
        task_id='spark_jar_task_2',
        databricks_conn_id=DATABRICKS_CONN_ID,
        existing_cluster_id=EXISTING_CLUSTER_ID,
        notebook_task={
            'notebook_path': NOTEBOOK_PATH,
        },
    )

    # Intermediate step before end
    dummy_task_2 = EmptyOperator(task_id='dummy_task_2')

    # Alternative path step
    dummy_task_3 = EmptyOperator(task_id='dummy_task_3')

    # End workflow - trigger_rule ensures it runs regardless of which branch was taken
    end_task = EmptyOperator(
        task_id='end_task',
        trigger_rule='none_failed_min_one_success',
    )

    # Define dependencies
    # start_task -> spark_jar_task -> dummy_task_1 -> branch_task
    # branch_task -> dummy_task_3 (path 1) OR spark_jar_task_2 -> dummy_task_2 (path 2)
    # Both paths converge at end_task
    start_task >> spark_jar_task >> dummy_task_1 >> branch_task
    branch_task >> [dummy_task_3, spark_jar_task_2]
    spark_jar_task_2 >> dummy_task_2 >> end_task
    dummy_task_3 >> end_task