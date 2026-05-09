from datetime import datetime, timedelta
from airflow import DAG
from airflow.providers.databricks.operators.databricks import DatabricksSubmitRunOperator
from airflow.operators.dummy import DummyOperator
from airflow.operators.python import BranchPythonOperator

def branch_func():
    """
    Branching logic to determine next execution path.
    Returns task_id of the next task to execute.
    """
    # Add actual branching condition logic here
    # Example: return 'dummy_task_3' or 'spark_jar_task_2'
    return 'dummy_task_3'

default_args = {
    'owner': 'airflow',
    'depends_on_past': False,
    'email_on_failure': False,
    'email_on_retry': False,
    'retries': 0,
    'retry_delay': timedelta(minutes=1),
}

with DAG(
    dag_id='test_dbx_aws_dag_reuse',
    schedule_interval=None,
    start_date=datetime(2023, 6, 6),
    catchup=False,
    default_args=default_args,
    tags=['databricks', 'example'],
) as dag:

    start_task = DummyOperator(
        task_id='start_task',
    )

    spark_jar_task = DatabricksSubmitRunOperator(
        task_id='spark_jar_task',
        json={
            'notebook_task': {
                'notebook_path': '/Users/sri.tikkireddy@databricks.com/workflow-mirroring/helloworld',
            },
            'existing_cluster_id': 'existing_cluster_id',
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

    dummy_task_3 = DummyOperator(
        task_id='dummy_task_3',
    )

    spark_jar_task_2 = DatabricksSubmitRunOperator(
        task_id='spark_jar_task_2',
        json={
            'notebook_task': {
                'notebook_path': '/Users/sri.tikkireddy@databricks.com/workflow-mirroring/helloworld',
            },
            'existing_cluster_id': 'existing_cluster_id',
        },
        retries=1,
        retry_delay=timedelta(minutes=5),
    )

    dummy_task_2 = DummyOperator(
        task_id='dummy_task_2',
    )

    end_task = DummyOperator(
        task_id='end_task',
        trigger_rule='one_success',
    )

    start_task >> spark_jar_task
    spark_jar_task >> dummy_task_1
    dummy_task_1 >> branch_task
    branch_task >> [dummy_task_3, spark_jar_task_2]
    spark_jar_task_2 >> dummy_task_2
    dummy_task_2 >> end_task