import json
from datetime import datetime, timedelta
from airflow import DAG
from airflow.operators.dummy import DummyOperator
from airflow.operators.python import BranchPythonOperator
from airflow.providers.databricks.operators.databricks import DatabricksSubmitRunOperator
from airflow.utils.trigger_rule import TriggerRule

def branch_func():
    """
    Branching logic.
    In a real scenario, this would contain logic to determine the path.
    For this example, we'll return 'dummy_task_3' as the default.
    """
    # Example condition: you could check a file, query, or variable
    # For now, we'll always go to dummy_task_3
    return 'dummy_task_3'

default_args = {
    'owner': 'airflow',
    'depends_on_past': False,
    'email_on_failure': False,
    'email_on_retry': False,
    'retries': 1,
    'retry_delay': timedelta(minutes=5),
}

with DAG(
    dag_id='test_dbx_aws_dag_reuse',
    default_args=default_args,
    description='Databricks notebook execution workflow with cluster reuse and branching logic',
    schedule_interval=None,
    start_date=datetime(2023, 6, 6),
    catchup=False,
    tags=['databricks', 'example'],
) as dag:

    start_task = DummyOperator(task_id='start_task')

    # Databricks notebook execution task
    notebook_task_config = {
        'existing_cluster_id': 'existing_cluster_id',
        'notebook_task': {
            'notebook_path': '/Users/sri.tikkireddy@databricks.com/workflow-mirroring/helloworld',
        },
    }
    spark_jar_task = DatabricksSubmitRunOperator(
        task_id='spark_jar_task',
        json=notebook_task_config,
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

    # Alternative Databricks notebook execution task
    spark_jar_task_2 = DatabricksSubmitRunOperator(
        task_id='spark_jar_task_2',
        json=notebook_task_config,
        retries=1,
        retry_delay=timedelta(minutes=5),
    )

    dummy_task_2 = DummyOperator(task_id='dummy_task_2')
    dummy_task_3 = DummyOperator(task_id='dummy_task_3')

    end_task = DummyOperator(
        task_id='end_task',
        trigger_rule=TriggerRule.ONE_SUCCESS,
    )

    # Define dependencies
    start_task >> spark_jar_task
    spark_jar_task >> dummy_task_1
    dummy_task_1 >> branch_task
    branch_task >> dummy_task_3
    branch_task >> spark_jar_task_2
    spark_jar_task_2 >> dummy_task_2
    dummy_task_2 >> end_task
    dummy_task_3 >> end_task