from datetime import datetime
from airflow import DAG
from airflow.operators.python import PythonOperator, BranchPythonOperator
from airflow.operators.dummy import DummyOperator
from airflow.providers.databricks.operators.databricks import DatabricksSubmitRunOperator
from airflow.utils.trigger_rule import TriggerRule

def branch_func():
    # Placeholder branch function - returns task_id for next step
    # In a real scenario, this would contain conditional logic
    return "dummy_task_3"

default_args = {
    'owner': 'airflow',
    'start_date': datetime(2023, 6, 6),
    'retries': 1,
    'retry_delay': timedelta(minutes=5),
}

with DAG(
    'test_dbx_aws_dag_reuse',
    default_args=default_args,
    description='Databricks notebook execution workflow with cluster reuse and branching logic',
    schedule_interval=None,
    catchup=False,
    tags=['databricks', 'example'],
) as dag:

    start_task = DummyOperator(task_id='start_task')
    
    spark_jar_task = DatabricksSubmitRunOperator(
        task_id='spark_jar_task',
        databricks_conn_id='databricks_default',
        existing_cluster_id='existing_cluster_id',
        notebook_task={
            'notebook_path': '/Users/sri.tikkireddy@databricks.com/workflow-mirroring/helloworld'
        },
        retries=1,
        retry_delay=timedelta(minutes=5)
    )
    
    dummy_task_1 = DummyOperator(task_id='dummy_task_1')
    
    branch_task = BranchPythonOperator(
        task_id='branch_task',
        python_callable=branch_func,
        retries=1,
        retry_delay=timedelta(minutes=5)
    )
    
    spark_jar_task_2 = DatabricksSubmitRunOperator(
        task_id='spark_jar_task_2',
        databricks_conn_id='databricks_default',
        existing_cluster_id='existing_cluster_id',
        notebook_task={
            'notebook_path': '/Users/sri.tikkireddy@databricks.com/workflow-mirroring/helloworld'
        },
        retries=1,
        retry_delay=timedelta(minutes=5)
    )
    
    dummy_task_2 = DummyOperator(task_id='dummy_task_2')
    dummy_task_3 = DummyOperator(task_id='dummy_task_3')
    
    end_task = DummyOperator(
        task_id='end_task',
        trigger_rule=TriggerRule.NONE_FAILED_MIN_ONE_SUCCESS
    )

    start_task >> spark_jar_task >> dummy_task_1 >> branch_task
    branch_task >> dummy_task_3 >> end_task
    branch_task >> spark_jar_task_2 >> dummy_task_2 >> end_task