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
    Returns task_id to follow: 'dummy_task_3' or 'spark_jar_task_2'
    """
    # Placeholder for actual branching logic
    # In production, implement condition evaluation based on upstream results,
    # XCom values, or external conditions
    import random
    return random.choice(['dummy_task_3', 'spark_jar_task_2'])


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

    # Execute Databricks notebook on existing cluster
    spark_jar_task = DatabricksSubmitRunOperator(
        task_id='spark_jar_task',
        databricks_conn_id='databricks_default',
        existing_cluster_id='existing_cluster_id',
        notebook_task={
            'notebook_path': '/Users/sri.tikkireddy@databricks.com/workflow-mirroring/helloworld',
        },
    )

    # Intermediate step
    dummy_task_1 = EmptyOperator(task_id='dummy_task_1')

    # Branch decision point
    branch_task = BranchPythonOperator(
        task_id='branch_task',
        python_callable=branch_func,
    )

    # Alternative path: Execute Databricks notebook
    spark_jar_task_2 = DatabricksSubmitRunOperator(
        task_id='spark_jar_task_2',
        databricks_conn_id='databricks_default',
        existing_cluster_id='existing_cluster_id',
        notebook_task={
            'notebook_path': '/Users/sri.tikkireddy@databricks.com/workflow-mirroring/helloworld',
        },
    )

    # Intermediate step before end (alternative path)
    dummy_task_2 = EmptyOperator(task_id='dummy_task_2')

    # Alternative path step
    dummy_task_3 = EmptyOperator(task_id='dummy_task_3')

    # End workflow - merge point for both branches
    end_task = EmptyOperator(
        task_id='end_task',
        trigger_rule='none_failed_min_one_success',
    )

    # Define task dependencies
    # start_task -> spark_jar_task -> dummy_task_1 -> branch_task
    # branch_task -> dummy_task_3 -> end_task
    # branch_task -> spark_jar_task_2 -> dummy_task_2 -> end_task
    start_task >> spark_jar_task >> dummy_task_1 >> branch_task
    branch_task >> [dummy_task_3, spark_jar_task_2]
    spark_jar_task_2 >> dummy_task_2 >> end_task
    dummy_task_3 >> end_task