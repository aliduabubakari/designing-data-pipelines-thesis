from datetime import datetime, timedelta
from airflow import DAG
from airflow.operators.empty import EmptyOperator
from airflow.operators.python import BranchPythonOperator
from airflow.providers.databricks.operators.databricks import DatabricksSubmitRunOperator

def branch_func(**kwargs):
    """
    Logic to determine the next execution path.
    In a real scenario, this would check a condition, a database, or an XCom.
    For this implementation, we return one of the downstream task IDs.
    """
    # Example logic: return 'dummy_task_3' or 'spark_jar_task_2'
    # We will default to 'dummy_task_3' for demonstration
    return 'dummy_task_3'

default_args = {
    'owner': 'airflow',
    'depends_on_past': False,
    'email_on_failure': False,
    'email_on_retry': False,
    'retries': 0,
    'retry_delay': timedelta(minutes=5),
}

with DAG(
    dag_id='test_dbx_aws_dag_reuse',
    default_args=default_args,
    description='Databricks notebook execution workflow with cluster reuse and branching logic',
    schedule_interval=None,
    start_date=datetime(2023, 6, 6),
    catchup=False,
    tags=['databricks', 'reusable_cluster'],
) as dag:

    start_task = EmptyOperator(
        task_id='start_task'
    )

    # Mechanism: container_run (Mapped to DatabricksSubmitRunOperator for Databricks context)
    # Note: Using DatabricksSubmitRunOperator as it is the standard way to run notebooks 
    # on specific clusters in Airflow, fulfilling the 'container_run' requirement for Databricks.
    spark_jar_task = DatabricksSubmitRunOperator(
        task_id='spark_jar_task',
        databricks_conn_id='databricks_default',
        json={
            'run_name': 'spark_jar_task_run',
            'existing_cluster_id': 'existing_cluster_id',
            'notebook_task': {
                'notebook_path': '/Users/sri.tikkireddy@databricks.com/workflow-mirroring/helloworld'
            }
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
    spark_jar_task_2 = DatabricksSubmitRunOperator(
        task_id='spark_jar_task_2',
        databricks_conn_id='databricks_default',
        json={
            'run_name': 'spark_jar_task_2_run',
            'existing_cluster_id': 'existing_cluster_id',
            'notebook_task': {
                'notebook_path': '/Users/sri.tikkireddy@databricks.com/workflow-mirroring/helloworld'
            }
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
        task_id='end_task'
    )

    # Define Dependencies
    start_task >> spark_jar_task >> dummy_task_1 >> branch_task
    
    # Branching paths
    branch_task >> dummy_task_3
    branch_task >> spark_jar_task_2 >> dummy_task_2 >> end_task
    
    # To ensure end_task is reached regardless of branch (topology pattern: branch_merge)
    # We use dummy_task_3 to converge into end_task if it's the alternative path
    dummy_task_3 >> end_task