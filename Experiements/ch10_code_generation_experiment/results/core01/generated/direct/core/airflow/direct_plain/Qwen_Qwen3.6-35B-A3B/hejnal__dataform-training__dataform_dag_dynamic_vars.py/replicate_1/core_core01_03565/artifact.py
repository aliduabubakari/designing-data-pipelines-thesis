from datetime import datetime, timedelta
from airflow import DAG
from airflow.operators.empty import EmptyOperator
from airflow.operators.python import PythonOperator
from airflow.utils.trigger_rule import TriggerRule
import time
from google.cloud import dataform_v1beta1 as dataform

default_args = {
    "owner": "airflow",
    "retries": 0,
    "retry_delay": timedelta(minutes=0),
    "start_date": datetime(2023, 1, 1),
}

with DAG(
    dag_id="hejnal__dataform-training__dataform_dag_dynamic_vars",
    default_args=default_args,
    description="Data transformation pipeline using Google Cloud Dataform",
    schedule_interval=None,
    catchup=False,
    params={
        "description_param": "default_description",
    },
    tags=["dataform", "transformation"],
) as dag:

    def parse_input_params(**kwargs):
        ti = kwargs["ti"]
        params = kwargs.get("params", {})
        description = params.get("description_param", "default")
        logical_date = kwargs.get("execution_date") or kwargs.get("data_interval_start")
        compilation_config = {
            "description": description,
            "logical_date": str(logical_date),
            "git_commitish": "full-version",
        }
        ti.xcom_push(key="compilation_result", value=compilation_config)
        return compilation_config

    def create_compilation_result(**kwargs):
        ti = kwargs["ti"]
        compilation_config = ti.xcom_pull(task_ids="parse_input_params", key="compilation_result")
        if not compilation_config:
            raise ValueError("Missing compilation config from previous task")

        client = dataform.DataformClient()
        parent = "projects/whejna-modelling-sandbox/locations/europe-west3/repositories/training-repo"

        compile_request = dataform.CompileCompilationRequest(
            parent=parent,
            compilation_result=dataform.CompilationResult(
                compilation_result_name="compilation_result",
                config=compilation_config,
            ),
        )
        response = client.compile_compilation_result(compile_request)
        comp_name = response.compilation_result.name
        ti.xcom_push(key="compilation_result_name", value=comp_name)
        return comp_name

    def create_workflow_invocation(**kwargs):
        ti = kwargs["ti"]
        comp_name = ti.xcom_pull(task_ids="create_compilation_result", key="compilation_result_name")
        if not comp_name:
            raise ValueError("Missing compilation result name")

        client = dataform.DataformClient()
        parent = "projects/whejna-modelling-sandbox/locations/europe-west3/repositories/training-repo"

        invocation_request = dataform.CreateWorkflowInvocationRequest(
            parent=parent,
            workflow_invocation=dataform.WorkflowInvocation(
                compilation_result=comp_name,
                fully_refresh_incremental_tables_enabled=True,
            ),
        )
        invocation = client.create_workflow_invocation(invocation_request)
        inv_name = invocation.name
        ti.xcom_push(key="workflow_invocation_name", value=inv_name)
        return inv_name

    def is_workflow_invocation_done(**kwargs):
        ti = kwargs["ti"]
        inv_name = ti.xcom_pull(task_ids="create_workflow_invocation", key="workflow_invocation_name")
        if not inv_name:
            raise ValueError("Missing workflow invocation name")

        client = dataform.DataformClient()
        poke_interval = kwargs.get("poke_interval", 60)
        timeout = kwargs.get("timeout", 3600)
        start_time = time.time()
        expected_statuses = {"SUCCEEDED", "FAILED"}

        while time.time() - start_time < timeout:
            get_request = dataform.GetWorkflowInvocationRequest(name=inv_name)
            invocation = client.get_workflow_invocation(get_request)
            status = invocation.state
            print(f"Workflow invocation status: {status}")
            if status in expected_statuses:
                if status == "FAILED":
                    raise RuntimeError(f"Workflow invocation failed with status: {status}")
                return True
            time.sleep(poke_interval)

        raise TimeoutError(f"Workflow invocation did not complete within {timeout} seconds")

    start = EmptyOperator(task_id="start")

    parse_input_params = PythonOperator(
        task_id="parse_input_params",
        python_callable=parse_input_params,
    )

    create_compilation_result = PythonOperator(
        task_id="create_compilation_result",
        python_callable=create_compilation_result,
    )

    create_workflow_invocation = PythonOperator(
        task_id="create_workflow_invocation",
        python_callable=create_workflow_invocation,
    )

    is_workflow_invocation_done = PythonOperator(
        task_id="is_workflow_invocation_done",
        python_callable=is_workflow_invocation_done,
        poke_interval=60,
        timeout=3600,
    )

    end = EmptyOperator(
        task_id="end",
        trigger_rule=TriggerRule.NONE_FAILED_MIN_ONE_SUCCESS,
    )

    start >> parse_input_params >> create_compilation_result >> create_workflow_invocation >> is_workflow_invocation_done >> end