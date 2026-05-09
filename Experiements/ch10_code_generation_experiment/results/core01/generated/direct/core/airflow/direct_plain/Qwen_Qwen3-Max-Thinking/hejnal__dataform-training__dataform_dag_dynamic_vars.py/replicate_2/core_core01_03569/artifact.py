from datetime import datetime, timedelta
from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.sensors.base import BaseSensorOperator
from google.cloud import dataform_v1beta1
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


def parse_input_params(**context):
    logical_date = context["logical_date"].isoformat()
    description_param = context["dag_run"].conf.get("description_param", "default_description")

    compilation_config = {
        "description_param": description_param,
        "logical_date": logical_date,
        "git_commitish": GIT_COMMITISH,
    }

    context["ti"].xcom_push(key="compilation_result", value=compilation_config)


def create_compilation_result(**context):
    client = dataform_v1beta1.DataformClient()

    compilation_config = context["ti"].xcom_pull(key="compilation_result", task_ids="parse_input_params")

    parent = f"projects/{PROJECT_ID}/locations/{REGION}/repositories/{REPOSITORY_ID}"

    compilation_request = dataform_v1beta1.CreateCompilationResultRequest(
        parent=parent,
        compilation_result=dataform_v1beta1.CompilationResult(
            code_compilation_config=dataform_v1beta1.CompilationResult.CodeCompilationConfig(
                default_database=PROJECT_ID,
                default_location=REGION,
                default_schema="default",
                assertion_schema="assertions",
                vars={
                    "description_param": compilation_config["description_param"],
                    "logical_date": compilation_config["logical_date"],
                },
            ),
            git_commitish=compilation_config["git_commitish"],
        ),
    )

    operation = client.create_compilation_result(request=compilation_request)
    result = operation.result()

    context["ti"].xcom_push(key="compilation_result_name", value=result.name)


def create_workflow_invocation(**context):
    client = dataform_v1beta1.DataformClient()

    compilation_result_name = context["ti"].xcom_pull(
        key="compilation_result_name", task_ids="create_compilation_result"
    )

    parent = f"projects/{PROJECT_ID}/locations/{REGION}/repositories/{REPOSITORY_ID}"

    invocation_request = dataform_v1beta1.CreateWorkflowInvocationRequest(
        parent=parent,
        workflow_invocation=dataform_v1beta1.WorkflowInvocation(
            compilation_result=compilation_result_name,
            invocation_config=dataform_v1beta1.WorkflowInvocation.InvocationConfig(
                included_targets=[],
                included_tags=[],
                excluded_tags=[],
                transitive_dependencies_included=True,
                fully_refresh_incremental_tables=True,
            ),
        ),
    )

    operation = client.create_workflow_invocation(request=invocation_request)
    result = operation.result()

    context["ti"].xcom_push(key="workflow_invocation_name", value=result.name)


class DataformWorkflowInvocationSensor(BaseSensorOperator):
    def __init__(
        self,
        project_id: str,
        region: str,
        repository_id: str,
        workflow_invocation_name: str,
        expected_statuses: list,
        **kwargs,
    ):
        super().__init__(**kwargs)
        self.project_id = project_id
        self.region = region
        self.repository_id = repository_id
        self.workflow_invocation_name = workflow_invocation_name
        self.expected_statuses = expected_statuses

    def poke(self, context):
        client = dataform_v1beta1.DataformClient()
        workflow_invocation = client.get_workflow_invocation(name=self.workflow_invocation_name)

        state = workflow_invocation.state.name
        self.log.info(f"Workflow invocation state: {state}")

        if state in self.expected_statuses:
            if state == "FAILED":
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

    is_workflow_invocation_done_task = DataformWorkflowInvocationSensor(
        task_id="is_workflow_invocation_done",
        project_id=PROJECT_ID,
        region=REGION,
        repository_id=REPOSITORY_ID,
        workflow_invocation_name='{{ ti.xcom_pull(key="workflow_invocation_name", task_ids="create_workflow_invocation") }}',
        expected_statuses=["SUCCEEDED", "FAILED"],
        poke_interval=30,
        timeout=3600,
    )

    end = PythonOperator(
        task_id="end",
        python_callable=lambda: None,
    )

    (
        start
        >> parse_input_params_task
        >> create_compilation_result_task
        >> create_workflow_invocation_task
        >> is_workflow_invocation_done_task
        >> end
    )