from prefect import flow, task
from prefect.tasks import task_input_hash
from typing import Any, Dict
import time
from datetime import datetime
import requests
from google.cloud import dataform_v1beta1
from google.api_core.exceptions import GoogleAPICallError

@task(retries=0, retry_delay_seconds=0, cache_key_fn=task_input_hash)
def parse_input_params(description_param: str, logical_date: str) -> Dict[str, Any]:
    """
    Parse input parameters and prepare compilation configuration.
    """
    compilation_config = {
        "git_commitish": "full-version",
        "params": {
            "description_param": description_param,
            "logical_date": logical_date
        }
    }
    return compilation_config

@task(retries=0, retry_delay_seconds=0)
def create_compilation_result(compilation_config: Dict[str, Any]) -> str:
    """
    Create Dataform compilation result with dynamic parameters.
    """
    client = dataform_v1beta1.DataformClient()
    
    parent = f"projects/whejna-modelling-sandbox/locations/europe-west3/repositories/training-repo"
    
    compilation_result = dataform_v1beta1.CompilationResult()
    compilation_result.git_commitish = compilation_config["git_commitish"]
    compilation_result.code_compilation_config.default_database = "bigquery"
    compilation_result.code_compilation_config.vars = compilation_config["params"]
    
    try:
        response = client.create_compilation_result(
            parent=parent,
            compilation_result=compilation_result
        )
        return response.name
    except GoogleAPICallError as e:
        raise Exception(f"Failed to create compilation result: {e}")

@task(retries=0, retry_delay_seconds=0)
def create_workflow_invocation(compilation_result_name: str) -> str:
    """
    Create and trigger Dataform workflow invocation.
    """
    client = dataform_v1beta1.DataformClient()
    
    parent = f"projects/whejna-modelling-sandbox/locations/europe-west3/repositories/training-repo"
    
    workflow_invocation = dataform_v1beta1.WorkflowInvocation()
    workflow_invocation.compilation_result = compilation_result_name
    workflow_invocation.invocation_config.fully_refresh_incremental_tables_enabled = True
    
    try:
        response = client.create_workflow_invocation(
            parent=parent,
            workflow_invocation=workflow_invocation
        )
        return response.name
    except GoogleAPICallError as e:
        raise Exception(f"Failed to create workflow invocation: {e}")

@task(retries=0, retry_delay_seconds=0)
def is_workflow_invocation_done(workflow_invocation_name: str) -> bool:
    """
    Monitor Dataform workflow invocation completion status.
    """
    client = dataform_v1beta1.DataformClient()
    
    while True:
        try:
            invocation = client.get_workflow_invocation(name=workflow_invocation_name)
            
            if invocation.state in [
                dataform_v1beta1.WorkflowInvocation.State.SUCCEEDED,
                dataform_v1beta1.WorkflowInvocation.State.FAILED,
                dataform_v1beta1.WorkflowInvocation.State.CANCELLED
            ]:
                if invocation.state == dataform_v1beta1.WorkflowInvocation.State.SUCCEEDED:
                    return True
                else:
                    raise Exception(f"Workflow invocation failed with state: {invocation.state}")
            
            time.sleep(30)
            
        except GoogleAPICallError as e:
            raise Exception(f"Failed to check workflow invocation status: {e}")

@flow(name="data-transformation-pipeline")
def data_transformation_pipeline(description_param: str, logical_date: str):
    """
    Data transformation pipeline using Google Cloud Dataform for data processing
    with parameter parsing, compilation, workflow invocation, and state monitoring.
    """
    # Event-driven scheduling - no fixed schedule defined
    compilation_config = parse_input_params(description_param, logical_date)
    compilation_result_name = create_compilation_result(compilation_config)
    workflow_invocation_name = create_workflow_invocation(compilation_result_name)
    is_workflow_invocation_done(workflow_invocation_name)

if __name__ == "__main__":
    # Example parameters - adjust as needed
    data_transformation_pipeline(
        description_param="example_description",
        logical_date=datetime.now().isoformat()
    )