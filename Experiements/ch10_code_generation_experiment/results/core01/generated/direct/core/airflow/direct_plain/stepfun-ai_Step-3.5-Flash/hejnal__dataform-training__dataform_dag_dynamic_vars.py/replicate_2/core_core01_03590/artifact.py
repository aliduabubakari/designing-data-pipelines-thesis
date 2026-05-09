from datetime import datetime, timedelta
from typing import Any, Dict

from airflow import DAG
from airflow.exceptions import AirflowException
from airflow.operators.dummy import DummyOperator
from airflow.operators.python import PythonOperator
from airflow.sensors.base import BaseSensorOperator
from airflow.utils.decorators import apply_defaults
from airflow.utils.trigger_rule import TriggerRule

try:
    from google.cloud import dataform_v1beta1
except ImportError:
    dataform_v1beta1 = None


def parse_input_params_func(
    description_param: str, logical_date: str, git_commitish: str, **context: Any
) -> Dict[str, Any]:
    """
    Parse input parameters and prepare compilation configuration.

    Args:
        description_param: Description parameter from DAG run config
        logical_date: Logical execution date (ds)
        git_commitish: Git commitish to use (full-version)

    Returns:
        Dictionary containing compilation configuration
    """
    compilation_config = {
        "description": description_param,
        "logical_date": logical_date,
        "git_commitish": git_commitish,
    }
    return compilation_config


def create_compilation_result_func(
    compilation_config: Dict[str, Any],
    project_id: str,
    region: str,
    repository_id: str,
    **context: Any,
) -> str:
    """
    Create Dataform compilation result with dynamic parameters.

    Args:
        compilation_config: Compilation configuration from previous task
        project_id: GCP project ID
        region: GCP region
        repository_id: Dataform repository ID

    Returns:
        Compilation result name
    """
    if dataform_v1beta1 is None:
        raise AirflowException(
            "google-cloud-dataform library is required but not installed."
        )

    client = dataform_v1beta1.DataformClient()
    parent = f"projects/{project_id}/locations/{region}/repositories/{repository_id}"

    compilation_result = dataform_v1beta1.CompilationResult(
        git_commitish=compilation_config["git_commitish"],
        # In a real implementation, you would add more compilation configuration
        # based on the compilation_config dictionary
    )

    request = dataform_v1beta1.CreateCompilationResultRequest(
        parent=parent,
        compilation_result=compilation_result,
    )

    operation = client.create_compilation_result(request=request)
    result = operation.result()

    return result.name


def create_workflow_invocation_func(
    compilation_result_name: str,
    project_id: str,
    region: str,
    repository_id: str,
    asynchronous: bool,
    fully_refresh_incremental_tables_enabled: bool,
    **context: Any,
) -> str:
    """
    Create and trigger Dataform workflow invocation.

    Args:
        compilation_result_name: Name of the compilation result
        project_id: GCP project ID
        region: GCP region
        repository_id: Dataform repository ID
        asynchronous: Whether to run asynchronously
        fully_refresh_incremental_tables_enabled: Whether to fully refresh incremental tables

    Returns:
        Workflow invocation name
    """
    if dataform_v1beta1 is None:
        raise AirflowException(
            "google-cloud-dataform library is required but not installed."
        )

    client = dataform_v1beta1.DataformClient()
    parent = f"projects/{project_id}/locations/{region}/repositories/{repository_id}"

    workflow_invocation = dataform_v1beta1.WorkflowInvocation(
        compilation_result=compilation_result_name,
        # In a real implementation, you would add more workflow configuration
    )

    request = dataform_v1beta1.CreateWorkflowInvocationRequest(
        parent=parent,
        workflow_invocation=workflow_invocation,
    )

    operation = client.create_workflow_invocation(request=request)
    result = operation.result()

    return result.name


def get_workflow_invocation_status(
    project_id: str, region: str, repository_id: str, workflow_invocation_name: str
) -> str:
    """
    Get the status of a Dataform workflow invocation.

    Args:
        project_id: GCP project ID
        region: GCP region
        repository_id: Dataform repository ID
        workflow_invocation_name: Name of the workflow invocation

    Returns:
        Status string (e.g., "SUCCEEDED", "FAILED", "RUNNING")
    """
    if dataform_v1beta1 is None:
        raise AirflowException(
            "google-cloud-dataform library is required but not installed."
        )

    client = dataform_v1beta1.DataformClient()
    name = f"projects/{project_id}/locations/{region}/repositories/{repository_id}/workflowInvocations/{workflow_invocation_name}"

    response = client.get_workflow_invocation(name=name)
    return response.state.name


class DataformWorkflowInvocationStatusSensor(BaseSensorOperator):
    """
    Sensor that polls Dataform workflow invocation status until it reaches an expected status.

    Attributes:
        project_id: GCP project ID
        region: GCP region
        repository_id: Dataform repository ID
        expected_statuses: List of expected statuses (e.g., ["SUCCEEDED", "FAILED"])
    """

    @apply_defaults
    def __init__(
        self,
        project_id: str,
        region: str,
        repository_id: str,
        expected_statuses: list,
        poke_interval: int = 30,
        timeout: int = 60 * 30,
        **kwargs: Any,
    ):
        super().__init__(poke_interval=poke_interval, timeout=timeout, **kwargs)
        self.project_id = project_id
        self.region = region
        self.repository_id = repository_id
        self.expected_statuses = expected_statuses

    def poke(self, context: Dict[str, Any]) -> bool:
        """
        Check if the workflow invocation has reached an expected status.

        Args:
            context: Airflow context

        Returns:
            True if status is in expected_statuses, False otherwise
        """
        try:
            workflow_invocation_name = context["ti"].xcom_pull(
                task_ids="create_workflow_invocation"
            )
            if not workflow_invocation_name:
                self.log.warning(
                    "No workflow invocation name found in XCom from create_workflow_invocation task."
                )
                return False

            status = get_workflow_invocation_status(
                self.project_id,
                self.region,
                self.repository_id,
                workflow_invocation_name,
            )
            self.log.info(
                f"Workflow invocation {workflow_invocation_name} status: {status}"
            )

            return status in self.expected_statuses
        except Exception as e:
            self.log.error(f"Error checking workflow invocation status: {e}")
            return False


default_args = {
    "retries": 0,
    "retry_delay": timedelta(minutes=0),
    "start_date": datetime(2023, 1, 1),
}

with DAG(
    dag_id="hejnal_dataform_training_dataform_dag_dynamic_vars",
    description="Data transformation pipeline using Google Cloud Dataform",
    schedule_interval=None,
    catchup=False,
    default_args=default_args,
    tags=["dataform", "training"],
    doc_md="""
    ## Data Transformation Pipeline
    This pipeline processes data using Google Cloud Dataform with dynamic parameter injection.
    """,
) as dag:

    start = DummyOperator(task_id="start")

    parse_input_params = PythonOperator(
        task_id="parse_input_params",
        python_callable=parse_input_params_func,
        op_kwargs={
            "description_param": "{{ dag_run.conf.description_param if dag_run else 'default_description' }}",
            "logical_date": "{{ ds }}",
            "git_commitish": "full-version",
        },
        retries=0,
    )

    create_compilation_result = PythonOperator(
        task_id="create_compilation_result",
        python_callable=create_compilation_result_func,
        op_kwargs={
            "project_id": "whejna-modelling-sandbox",
            "region": "europe-west3",
            "repository_id": "training-repo",
        },
        retries=0,
    )

    create_workflow_invocation = PythonOperator(
        task_id="create_workflow_invocation",
        python_callable=create_workflow_invocation_func,
        op_kwargs={
            "project_id": "whejna-modelling-sandbox",
            "region": "europe-west3",
            "repository_id": "training-repo",
            "asynchronous": True,
            "fully_refresh_incremental_tables_enabled": True,
        },
        retries=0,
    )

    is_workflow_invocation_done = DataformWorkflowInvocationStatusSensor(
        task_id="is_workflow_invocation_done",
        project_id="whejna-modelling-sandbox",
        region="europe-west3",
        repository_id="training-repo",
        expected_statuses=["SUCCEEDED", "FAILED"],
        poke_interval=30,
        timeout=60 * 30,
        retries=0,
    )

    end = DummyOperator(
        task_id="end", trigger_rule=TriggerRule.ONE_SUCCESS  # End even if workflow fails
    )

    start >> parse_input_params >> create_compilation_result >> create_workflow_invocation >> is_workflow_invocation_done >> end