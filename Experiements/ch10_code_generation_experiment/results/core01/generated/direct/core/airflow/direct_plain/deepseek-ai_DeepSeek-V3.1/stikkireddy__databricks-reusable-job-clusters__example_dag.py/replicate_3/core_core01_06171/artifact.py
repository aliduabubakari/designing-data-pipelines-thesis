from airflow import DAG
from airflow.operators.python import PythonOperator, BranchPythonOperator
from airflow.operators.dummy import DummyOperator
from airflow.providers.databricks.operators.databricks import DatabricksSubmitRunOperator
from datetime import datetime, timedelta

default_args = {
    'owner': 'airflow',
    'depends_on_past': False,
    'start_date': datetime(2023, 6, 6),
    'retries': 1,
    'retry_delay': timedelta(minutes=5),
}

def branch_func():
    # Example branching logic - replace with actual condition
    condition_met = True  # Placeholder condition
    if condition_met:
        return 'dummy_task_3'
    else:
        return 'spark_jar_task_2'

with DAG(
    'test_dbx_aws_dag_reuse',
    default_args=default_args,
    schedule_interval=None,
    catchup=False,
    tags=['example', 'databricks'],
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
    end_task = DummyOperator(task_id='end_task', trigger_rule='none_failed')

    start_task >> spark_jar_task >> dummy_task_1 >> branch_task
    branch_task >> dummy_task_3 >> end_task
    branch_task >> spark_jar_task_2 >> dummy_task_2 >> end_task