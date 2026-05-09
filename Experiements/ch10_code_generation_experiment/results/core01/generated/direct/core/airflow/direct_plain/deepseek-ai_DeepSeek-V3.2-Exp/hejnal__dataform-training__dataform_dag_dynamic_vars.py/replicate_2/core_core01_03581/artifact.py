import json
import os
from datetime import datetime, timedelta
from typing import Any, Dict

from airflow import DAG
from airflow.decorators import task
from airflow.exceptions import AirflowException
from airflow.operators.python import PythonOperator
from airflow.sensors.python import PythonSensor
from google.cloud import dataform_v1beta1

default_args = {
    "owner": "airflow",
    "depends_on_past": False,
    "email_on_failure": False,
    "email_on_retry": False,
    "retries": 0,
    "retry_delay": timedelta(minutes=5),
}

with DAG(
    dag_id="data-transformation-pipeline",
    description="Data transformation pipeline using Google Cloud Dataform",
    schedule_interval=None,
    start_date=datetime(2023, 1, 1),
    catchup=False,
    default_args=default_args,
    tags=["dataform", "gcp", "data-transformation"],
) as dag:

    @task(task_id="start")
    def start_task():
        """Pipeline start marker."""
        print("Starting Dataform transformation pipeline")

    @task(task_id="parse_input_params")
    def parse_input_params(description_param: str, logical_date: str) -> Dict[str, Any]:
        """
        Parse input parameters and prepare compilation configuration.
        
        Args:
            description_param: Description parameter for the compilation
            logical_date: Logical date for the DAG run
            
        Returns:
            Dictionary with compilation configuration
        """
        print(f"Parsing input parameters: description_param={description_param}, logical_date={logical_date}")
        
        compilation_config = {
            "git_commitish": "full-version",
            "code_compilation_config": {
                "vars": {
                    "description_param": description_param,
                    "logical_date": logical_date
                }
            }
        }
        
        print(f"Compilation config prepared: {json.dumps(compilation_config, indent=2)}")
        return compilation_config

    @task(task_id="create_compilation_result")
    def create_compilation_result_task(compilation_result: Dict[str, Any]) -> str:
        """
        Create Dataform compilation result with dynamic parameters.
        
        Args:
            compilation_result: Compilation configuration from previous step
            
        Returns:
            Compilation result name
        """
        project_id = "whejna-modelling-sandbox"
        region = "europe-west3"
        repository_id = "training-repo"
        
        print(f"Creating compilation result for project: {project_id}, region: {region}, repository: {repository_id}")
        
        client = dataform_v1beta1.DataformClient()
        
        parent = f"projects/{project_id}/locations/{region}/repositories/{repository_id}"
        
        request = dataform_v1beta1.CreateCompilationResultRequest(
            parent=parent,
            compilation_result=dataform_v1beta1.CompilationResult(
                git_commitish=compilation_result.get("git_commitish", "full-version"),
                code_compilation_config=dataform_v1beta1.CompilationResult.CodeCompilationConfig(
                    vars=compilation_result.get("code_compilation_config", {}).get("vars", {})
                )
            )
        )
        
        response = client.create_compilation_result(request=request)
        compilation_result_name = response.name
        
        print(f"Compilation result created: {compilation_result_name}")
        return compilation_result_name

    @task(task_id="create_workflow_invocation")
    def create_workflow_invocation_task(compilation_result_name: str) -> str:
        """
        Create and trigger Dataform workflow invocation.
        
        Args:
            compilation_result_name: Name of the compilation result to use
            
        Returns:
            Workflow invocation name
        """
        project_id = "whejna-modelling-sandbox"
        region = "europe-west3"
        repository_id = "training-repo"
        
        print(f"Creating workflow invocation for compilation result: {compilation_result_name}")
        
        client = dataform_v1beta1.DataformClient()
        
        parent = f"projects/{project_id}/locations/{region}/repositories/{repository_id}"
        
        request = dataform_v1beta1.CreateWorkflowInvocationRequest(
            parent=parent,
            workflow_invocation=dataform_v1beta1.WorkflowInvocation(
                compilation_result=compilation_result_name,
                invocation_config=dataform_v1beta1.InvocationConfig(
                    fully_refresh_incremental_tables_enabled=True
                )
            )
        )
        
        response = client.create_workflow_invocation(request=request)
        workflow_invocation_name = response.name
        
        print(f"Workflow invocation created: {workflow_invocation_name}")
        return workflow_invocation_name

    @task.sensor(task_id="is_workflow_invocation_done", poke_interval=30, timeout=3600, mode="poke")
    def is_workflow_invocation_done_sensor(workflow_invocation_name: str) -> bool:
        """
        Monitor Dataform workflow invocation completion status.
        
        Args:
            workflow_invocation_name: Name of the workflow invocation to monitor
            
        Returns:
            True if workflow invocation is done, False otherwise
        """
        print(f"Checking workflow invocation status: {workflow_invocation_name}")
        
        client = dataform_v1beta1.DataformClient()
        
        request = dataform_v1beta1.GetWorkflowInvocationRequest(
            name=workflow_invocation_name
        )
        
        response = client.get_workflow_invocation(request=request)
        
        state = response.state
        print(f"Current workflow invocation state: {state.name}")
        
        expected_states = [
            dataform_v1beta1.WorkflowInvocation.State.SUCCEEDED,
            dataform_v1beta1.WorkflowInvocation.State.FAILED,
            dataform_v1beta1.WorkflowInvocation.State.CANCELLED
        ]
        
        if state in expected_states:
            if state == dataform_v1beta1.WorkflowInvocation.State.SUCCEEDED:
                print("Workflow invocation succeeded!")
                return True
            else:
                error_msg = f"Workflow invocation failed with state: {state.name}"
                print(error_msg)
                raise AirflowException(error_msg)
        
        return False

    @task(task_id="end")
    def end_task():
        """Pipeline completion marker."""
        print("Dataform transformation pipeline completed successfully")

    # Set up task dependencies
    start = start_task()
    parse_params = parse_input_params(
        description_param="{{ dag_run.conf.get('description_param', 'default_description') }}",
        logical_date="{{ ds }}"
    )
    create_compilation = create_compilation_result_task(parse_params)
    create_invocation = create_workflow_invocation_task(create_compilation)
    monitor_invocation = is_workflow_invocation_done_sensor(create_invocation)
    end = end_task()

    # Define task dependencies
    start >> parse_params >> create_compilation >> create_invocation >> monitor_invocation >> end