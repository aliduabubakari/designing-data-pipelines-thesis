from datetime import datetime, timedelta
from airflow import DAG
from airflow.operators.dummy import DummyOperator
from airflow.operators.python import BranchPythonOperator
from airflow.providers.databricks.operators.databricks import DatabricksSubmitRunOperator
from airflow.utils.trigger_rule import TriggerRule

default_args = {
    'owner': 'airflow',
    'depends_on_past': False,
    'email_on_failure': False,
    'email_on_retry': False,
    'retries': 1,
    'retry_delay': timedelta(minutes=5),
}

def branch_func():
    # Example branching logic - modify as needed
    # This could check a condition from previous tasks or external source
    import random
    if random.choice([True, False]):
        return 'dummy_task_3'
    else:
        return 'spark_jar_task_2'

with DAG(
    dag_id='stikkireddy__databricks-reusable-job-clusters__example_dag',
    default_args=default_args,
    description='Databricks notebook execution workflow with cluster reuse and branching logic',
    schedule_interval=None,
    start_date=datetime(2023, 6, 6),
    catchup=False,
    tags=['databricks', 'notebook', 'branching'],
) as dag:
    
    start_task = DummyOperator(task_id='start_task')
    
    spark_jar_task = DatabricksSubmitRunOperator(
        task_id='spark_jar_task',
        databricks_conn_id='databricks_default',
        existing_cluster_id='existing_cluster_id',
        notebook_task={
            'notebook_path': '/Users/sri.tikkireddy@databricks.com/workflow-mirroring/helloworld',
        },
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
    
    spark_jar_task_2 = DatabricksSubmitRunOperator(
        task_id='spark_jar_task_2',
        databricks_conn_id='databricks_default',
        existing_cluster_id='existing_cluster_id',
        notebook_task={
            'notebook_path': '/Users/sri.tikkireddy@databricks.com/workflow-mirroring/helloworld',
        },
        retries=1,
        retry_delay=timedelta(minutes=5),
    )
    
    dummy_task_2 = DummyOperator(task_id='dummy_task_2')
    
    dummy_task_3 = DummyOperator(task_id='dummy_task_3')
    
    end_task = DummyOperator(
        task_id='end_task',
        trigger_rule=TriggerRule.ALL_DONE,
    )
    
    # Set up dependencies
    start_task >> spark_jar_task
    spark_jar_task >> dummy_task_1
    dummy_task_1 >> branch_task
    branch_task >> dummy_task_3
    branch_task >> spark_jar_task_2
    spark_jar_task_2 >> dummy_task_2
    dummy_task_2 >> end_task
    dummy_task_3 >> end_task