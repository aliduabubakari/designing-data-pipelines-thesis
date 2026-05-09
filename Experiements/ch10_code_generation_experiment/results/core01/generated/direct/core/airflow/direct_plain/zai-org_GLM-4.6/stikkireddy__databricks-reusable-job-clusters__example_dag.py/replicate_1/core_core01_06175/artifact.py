from __future__ import annotations

import pendulum

from airflow.models.dag import DAG
from airflow.operators.dummy import DummyOperator
from airflow.operators.python import BranchPythonOperator
from airflow.providers.databricks.operators.databricks import DatabricksRunNowOperator

default_args = {
    "owner": "airflow",
    "retries": 1,
    "retry_delay": pendulum.duration(minutes=5),
}

with DAG(
    dag_id="stikkireddy__databricks-reusable-job-clusters__example_dag",
    dag_display_name="test_dbx_aws_dag_reuse",
    default_args=default_args,
    start_date=pendulum.datetime(2023, 6, 6, tz="UTC"),
    schedule_interval=None,
    catchup=False,
    tags=["databricks", "notebook", "branching"],
) as dag:
    
    start_task = DummyOperator(
        task_id="start_task",
    )

    spark_jar_task = DatabricksRunNowOperator(
        task_id="spark_jar_task",
        databricks_conn_id="databricks_default",
        notebook_path="/Users/sri.tikkireddy@databricks.com/workflow-mirroring/helloworld",
        existing_cluster_id="existing_cluster_id",
    )

    dummy_task_1 = DummyOperator(
        task_id="dummy_task_1",
    )

    def branch_func(**kwargs):
        """Branching function to determine next execution path."""
        # Add your branching logic here
        # For example, return 'spark_jar_task_2' or 'dummy_task_3' based on conditions
        return "spark_jar_task_2"

    branch_task = BranchPythonOperator(
        task_id="branch_task",
        python_callable=branch_func,
    )

    spark_jar_task_2 = DatabricksRunNowOperator(
        task_id="spark_jar_task_2",
        databricks_conn_id="databricks_default",
        notebook_path="/Users/sri.tikkireddy@databricks.com/workflow-mirroring/helloworld",
        existing_cluster_id="existing_cluster_id",
    )

    dummy_task_2 = DummyOperator(
        task_id="dummy_task_2",
    )

    dummy_task_3 = DummyOperator(
        task_id="dummy_task_3",
    )

    end_task = DummyOperator(
        task_id="end_task",
        trigger_rule="none_failed",
    )

    # Define task dependencies
    start_task >> spark_jar_task
    spark_jar_task >> dummy_task_1
    dummy_task_1 >> branch_task
    branch_task >> [dummy_task_3, spark_jar_task_2]
    spark_jar_task_2 >> dummy_task_2
    dummy_task_2 >> end_task
    dummy_task_3 >> end_task