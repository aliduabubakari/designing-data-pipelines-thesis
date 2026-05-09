from datetime import datetime, timedelta
from airflow import DAG
from airflow.operators.dummy import DummyOperator
from airflow.operators.python import BranchPythonOperator
from airflow.providers.databricks.operators.databricks import DatabricksSubmitRunOperator

default_args = {
    'owner': 'airflow',
    'depends_on_past': False,
    'start_date': datetime(2023, 6, 6),
    'retries': 0,
    'retry_delay': timedelta(minutes=5),
}

def branch_func(**kwargs):
    """
    Branch function to determine the execution path.
    Returns the task ID to execute next.
    """
    # Example branching logic - can be customized based on business requirements
    # For demonstration, we'll use a simple condition
    # In real scenarios, this could check variables, XCom values, or external conditions
    import random
    return 'spark_jar_task_2' if random.choice([True, False]) else 'dummy_task_3'

with DAG(
    dag_id='stikkireddy__databricks-reusable-job-clusters__example_dag',
    default_args=default_args,
    schedule_interval=None,
    catchup=False,
    tags=['databricks', 'example'],
    description='Databricks notebook execution workflow with cluster reuse and branching logic',
) as dag:
    
    start_task = DummyOperator(
        task_id='start_task',
    )
    
    spark_jar_task = DatabricksSubmitRunOperator(
        task_id='spark_jar_task',
        databricks_conn_id='databricks_default',
        existing_cluster_id='existing_cluster_id',
        notebook_task={
            'notebook_path': '/Users/sri.tikkireddy@databricks.com/workflow-mirroring/helloworld'
        },
        retries=1,
        retry_delay=timedelta(minutes=5),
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
    
    spark_jar_task_2 = DatabricksSubmitRunOperator(
        task_id='spark_jar_task_2',
        databricks_conn_id='databricks_default',
        existing_cluster_id='existing_cluster_id',
        notebook_task={
            'notebook_path': '/Users/sri.tikkireddy@databricks.com/workflow-mirroring/helloworld'
        },
        retries=1,
        retry_delay=timedelta(minutes=5),
    )
    
    dummy_task_2 = DummyOperator(
        task_id='dummy_task_2',
    )
    
    dummy_task_3 = DummyOperator(
        task_id='dummy_task_3',
    )
    
    end_task = DummyOperator(
        task_id='end_task',
        trigger_rule='none_failed_or_skipped',
    )
    
    # Define task dependencies according to the control flow
    start_task >> spark_jar_task >> dummy_task_1 >> branch_task
    branch_task >> [dummy_task_3, spark_jar_task_2]
    spark_jar_task_2 >> dummy_task_2 >> end_task
    dummy_task_3 >> end_task