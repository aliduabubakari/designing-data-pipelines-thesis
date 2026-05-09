from datetime import datetime, timedelta
from airflow import DAG
from airflow.operators.dummy import DummyOperator
from airflow.operators.python import BranchPythonOperator
from airflow.providers.databricks.operators.databricks import DatabricksRunNowOperator
from airflow.utils.trigger_rule import TriggerRule

default_args = {
    'owner': 'airflow',
    'depends_on_past': False,
    'start_date': datetime(2023, 6, 6),
    'retries': 0,
    'retry_delay': timedelta(minutes=5),
}

def branch_func(**kwargs):
    """
    Branch function to determine which path to take.
    Returns the task_id to follow.
    """
    # For this example, we'll randomly choose between the two paths
    # In a real scenario, this would be based on some condition
    import random
    return 'spark_jar_task_2' if random.choice([True, False]) else 'dummy_task_3'


with DAG(
    dag_id='stikkireddy__databricks-reusable-job-clusters__example_dag',
    dag_display_name='test_dbx_aws_dag_reuse',
    description='Databricks notebook execution workflow with cluster reuse and branching logic',
    default_args=default_args,
    schedule_interval=None,
    catchup=False,
    tags=['databricks', 'branching'],
) as dag:
    
    # Start task
    start_task = DummyOperator(
        task_id='start_task',
    )
    
    # First Databricks notebook execution
    spark_jar_task = DatabricksRunNowOperator(
        task_id='spark_jar_task',
        databricks_conn_id='databricks_default',
        existing_cluster_id='existing_cluster_id',
        notebook_path='/Users/sri.tikkireddy@databricks.com/workflow-mirroring/helloworld',
        retries=1,
        retry_delay=timedelta(minutes=5),
    )
    
    # Intermediate dummy task
    dummy_task_1 = DummyOperator(
        task_id='dummy_task_1',
    )
    
    # Branching task to determine execution path
    branch_task = BranchPythonOperator(
        task_id='branch_task',
        python_callable=branch_func,
        retries=1,
        retry_delay=timedelta(minutes=5),
    )
    
    # Alternative Databricks notebook execution
    spark_jar_task_2 = DatabricksRunNowOperator(
        task_id='spark_jar_task_2',
        databricks_conn_id='databricks_default',
        existing_cluster_id='existing_cluster_id',
        notebook_path='/Users/sri.tikkireddy@databricks.com/workflow-mirroring/helloworld',
        retries=1,
        retry_delay=timedelta(minutes=5),
    )
    
    # Dummy task for alternative path
    dummy_task_3 = DummyOperator(
        task_id='dummy_task_3',
    )
    
    # Intermediate dummy task before end
    dummy_task_2 = DummyOperator(
        task_id='dummy_task_2',
        trigger_rule=TriggerRule.NONE_FAILED,
    )
    
    # End task
    end_task = DummyOperator(
        task_id='end_task',
        trigger_rule=TriggerRule.NONE_FAILED,
    )
    
    # Set up dependencies
    start_task >> spark_jar_task
    spark_jar_task >> dummy_task_1
    dummy_task_1 >> branch_task
    branch_task >> [dummy_task_3, spark_jar_task_2]
    spark_jar_task_2 >> dummy_task_2
    dummy_task_2 >> end_task
    dummy_task_3 >> end_task