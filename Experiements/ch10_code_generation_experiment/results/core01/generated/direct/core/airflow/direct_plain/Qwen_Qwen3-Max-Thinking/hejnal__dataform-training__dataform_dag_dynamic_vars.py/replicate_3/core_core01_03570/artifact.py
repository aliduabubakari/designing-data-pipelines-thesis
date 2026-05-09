from datetime import datetime, timedelta
from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.sensors.base import BaseSensorOperator
from airflow.utils.context import Context
from google.cloud import dataform_v1beta1
from google.api_core.operation import Operation
import time


default_args = {
    "owner": "dataform-training",
    "depends_on_past": False,
    "email_on_failure": False,
    "email_on_retry": False,
    "retries": 0,
    "retry_delay": timedelta(minutes=0),
}

PROJECT_ID = "whejna-modelling-sandbox"
REGION = "europe-west3"
REPOSITORY_ID = "training-repo"
GIT_COMMITISH = "full-version"


def parse_input_params_callable(**context):
    logical_date = context["logical_date"].isoformat()
    description_param = context["dag_run"].conf.get("description_param", "default_description")
    compilation_config = {
        "description_param": description_param,
        "logical_date": logical_date,
        "git_commitish": GIT_COMMITISH,
    }
    context["ti"].xcom_push(key="compilation_result", value=compilation_config)


def create_compilation_result_callable(**context):
    client = dataform_v1beta1.DataformClient()
    parent = f"projects/{PROJECT_ID}/locations/{REGION}/repositories/{REPOSITORY_ID}"
    compilation_config = context["ti"].xcom_pull(key="compilation_result", task_ids="parse_input_params")

    compilation_request = dataform_v1beta1.CreateCompilationResultRequest(
        parent=parent,
        compilation_result=dataform_v1beta1.CompilationResult(
            git_commitish=compilation_config["git_commitish"],
            code_compilation_config=dataform_v1beta1.CompilationResult.CodeCompilationConfig(
                default_database=PROJECT_ID,
                default_location=REGION,
            ),
        ),
    )
    operation = client.create_compilation_result(request=compilation_request)
    result = operation.result()
    compilation_result_name = result.name
    context["ti"].xcom_push(key="compilation_result_name", value=compilation_result_name)


def create_workflow_invocation_callable(**context):
    client = dataform_v1beta1.DataformClient()
    parent = f"projects/{PROJECT_ID}/locations/{REGION}/repositories/{REPOSITORY_ID}"
    compilation_result_name = context["ti"].xcom_pull(
        key="compilation_result_name", task_ids="create_compilation_result"
    )

    invocation_request = dataform_v1beta1.CreateWorkflowInvocationRequest(
        parent=parent,
        workflow_invocation=dataform_v1beta1.WorkflowInvocation(
            compilation_result=compilation_result_name,
            fully_refresh_incremental_tables=True,
        ),
    )
    operation = client.create_workflow_invocation(request=invocation_request)
    workflow_invocation = operation.result()
    workflow_invocation_name = workflow_invocation.name
    context["ti"].xcom_push(key="workflow_invocation_name", value=workflow_invocation_name)


class DataformWorkflowInvocationSensor(BaseSensorOperator):
    def __init__(
        self,
        project_id: str,
        region: str,
        repository_id: str,
        workflow_invocation_name: str,
        expected_statuses: list,
        *args,
        **kwargs,
    ):
        super().__init__(*args, **kwargs)
        self.project_id = project_id
        self.region = region
        self.repository_id = repository_id
        self.workflow_invocation_name = workflow_invocation_name
        self.expected_statuses = expected_statuses

    def poke(self, context: Context) -> bool:
        client = dataform_v1beta1.DataformClient()
        request = dataform_v1beta1.GetWorkflowInvocationRequest(
            name=self.workflow_invocation_name
        )
        response = client.get_workflow_invocation(request=request)
        state = dataform_v1beta1.WorkflowInvocation.State(response.state)
        state_name = state.name

        self.log.info(f"Current workflow invocation state: {state_name}")
        if state_name in self.expected_statuses:
            if state_name == "FAILED":
                raise RuntimeError("Dataform workflow invocation failed.")
            return True
        return False


with DAG(
    dag_id="hejnal__dataform-training__dataform_dag_dynamic_vars.py",
    default_args=default_args,
    description="Data transformation pipeline using Google Cloud Dataform",
    schedule_interval=None,
    start_date=datetime(2023, 1, 1),
    catchup=False,
    tags=["dataform", "gcp"],
) as dag:

    start = PythonOperator(
        task_id="start",
        python_callable=lambda: None,
    )

    parse_input_params = PythonOperator(
        task_id="parse_input_params",
        python_callable=parse_input_params_callable,
    )

    create_compilation_result = PythonOperator(
        task_id="create_compilation_result",
        python_callable=create_compilation_result_callable,
    )

    create_workflow_invocation = PythonOperator(
        task_id="create_workflow_invocation",
        python_callable=create_workflow_invocation_callable,
    )

    is_workflow_invocation_done = DataformWorkflowInvocationSensor(
        task_id="is_workflow_invocation_done",
        project_id=PROJECT_ID,
        region=REGION,
        repository_id=REPOSITORY_ID,
        workflow_invocation_name='{{ ti.xcom_pull(task_ids="create_workflow_invocation", key="workflow_invocation_name") }}',
        expected_statuses=["SUCCEEDED", "FAILED"],
        poke_interval=30,
        timeout=3600,
    )

    end = PythonOperator(
        task_id="end",
        python_callable=lambda: None,
    )

    start >> parse_input_params >> create_compilation_result >> create_workflow_invocation >> is_workflow_invocation_done >> end