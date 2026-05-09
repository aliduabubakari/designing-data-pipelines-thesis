"""
Data Transformation Pipeline using Google Cloud Dataform.

This DAG processes data using Google Cloud Dataform with dynamic parameter injection,
including parameter parsing, compilation, workflow invocation, and state monitoring.
"""

from datetime import datetime, timedelta
from typing import Any, Dict
import time

from airflow import DAG
from airflow.operators.empty import EmptyOperator
from airflow.operators.python import PythonOperator
from airflow.providers.google.cloud.hooks.dataform import DataformHook

# Default arguments for the DAG
default_args = {
    "owner": "airflow",
    "depends_on_past": False,
    "email_on_failure": False,
    "email_on_retry": False,
    "retries": 0,
    "retry_delay": timedelta(minutes=0),
}

# Constants
PROJECT_ID = "whejna-modelling-sandbox"
REGION = "europe-west3"
REPOSITORY_ID = "training-repo"


def parse_input_params(**context: Any) -> Dict[str, Any]:
    """
    Parse input parameters and prepare compilation configuration.

    Returns compilation result configuration with git commitish.
    """
    logical_date = context.get("logical_date")
    ds = context.get("ds")

    compilation_config = {
        "git_commitish": "full-version",
        "logical_date": str(logical_date) if logical_date else ds,
    }

    return compilation_config


def create_compilation_result(**context: Any) -> str:
    """
    Create Dataform compilation result with dynamic parameters.

    Returns the compilation result name.
    """
    from google.cloud.dataform_v1beta1 import CompilationResult
    from google.cloud.dataform_v1beta1 import CreateCompilationResultRequest

    hook = DataformHook(gcp_conn_id="google_cloud_default")
    client = hook.get_client()

    parent = (
        f"projects/{PROJECT_ID}/locations/{REGION}/repositories/{REPOSITORY_ID}"
    )

    parsed_params = context["ti"].xcom_pull(task_ids="parse_input_params")
    git_commitish = (
        parsed_params.get("git_commitish", "full-version")
        if parsed_params
        else "full-version"
    )

    compilation_result = CompilationResult(
        git_commitish=git_commitish,
    )

    request = CreateCompilationResultRequest(
        parent=parent,
        compilation_result=compilation_result,
    )

    response = client.create_compilation_result(request=request)

    return response.name


def create_workflow_invocation(**context: Any) -> str:
    """
    Create and trigger Dataform workflow invocation.

    Returns the workflow invocation name.
    """
    from google.cloud.dataform_v1beta1 import WorkflowInvocation
    from google.cloud.dataform_v1beta1 import CreateWorkflowInvocationRequest

    hook = DataformHook(gcp_conn_id="google_cloud_default")
    client = hook.get_client()

    compilation_result_name = context["ti"].xcom_pull(
        task_ids="create_compilation_result"
    )

    parent = (
        f"projects/{PROJECT_ID}/locations/{REGION}/repositories/{REPOSITORY_ID}"
    )

    workflow_invocation = WorkflowInvocation(
        compilation_result=compilation_result_name,
        invocation_config=WorkflowInvocation.InvocationConfig(
            fully_refresh_incremental_tables_enabled=True,
        ),
    )

    request = CreateWorkflowInvocationRequest(
        parent=parent,
        workflow_invocation=workflow_invocation,
    )

    response = client.create_workflow_invocation(request=request)

    return response.name


def wait_for_workflow_invocation(**context: Any) -> bool:
    """
    Monitor Dataform workflow invocation completion status.

    Polls until the workflow invocation reaches SUCCEEDED or FAILED state.
    """
    from google.cloud.dataform_v1beta1 import GetWorkflowInvocationRequest
    from google.cloud.dataform_v1beta1 import WorkflowInvocation

    hook = DataformHook(gcp_conn_id="google_cloud_default")
    client = hook.get_client()

    workflow_invocation_name = context["ti"].xcom_pull(
        task_ids="create_workflow_invocation"
    )

    expected_states = {WorkflowInvocation.State.SUCCEEDED}
    failure_states = {
        WorkflowInvocation.State.FAILED,
        WorkflowInvocation.State.CANCELLED,
    }

    timeout = 3600
    poke_interval = 60
    start_time = time.time()

    while time.time() - start_time < timeout:
        request = GetWorkflowInvocationRequest(name=workflow_invocation_name)
        response = client.get_workflow_invocation(request=request)

        if response.state in expected_states:
            return True

        if response.state in failure_states:
            raise Exception(
                f"Workflow invocation failed with state: {response.state.name}"
            )

        time.sleep(poke_interval)

    raise Exception(f"Workflow invocation timed out after {timeout} seconds")


with DAG(
    dag_id="data-transformation-pipeline",
    default_args=default_args,
    description=(
        "Data transformation pipeline using Google Cloud Dataform "
        "with dynamic parameter injection"
    ),
    schedule_interval=None,
    start_date=datetime(2024, 1, 1),
    catchup=False,
    tags=["dataform", "data-transformation", "gcp"],
) as dag:

    start = EmptyOperator(task_id="start")

    parse_input_params_task = PythonOperator(
        task_id="parse_input_params",
        python_callable=parse_input_params,
    )

    create_compilation_result_task = PythonOperator(
        task_id="create_compilation_result",
        python_callable=create_compilation_result,
    )

    create_workflow_invocation_task = PythonOperator(
        task_id="create_workflow_invocation",
        python_callable=create_workflow_invocation,
    )

    is_workflow_invocation_done_task = PythonOperator(
        task_id="is_workflow_invocation_done",
        python_callable=wait_for_workflow_invocation,
    )

    end = EmptyOperator(task_id="end")

    (
        start
        >> parse_input_params_task
        >> create_compilation_result_task
        >> create_workflow_invocation_task
        >> is_workflow_invocation_done_task
        >> end
    )