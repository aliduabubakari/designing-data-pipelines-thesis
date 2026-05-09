from prefect import flow, task
from prefect.tasks import task_inputs
from typing import Any, Dict
import time
import requests
from google.cloud import dataform_v1beta1
from google.api_core.exceptions import GoogleAPICallError

@task
def start():
    """Pipeline start marker."""
    print("Pipeline started")

@task
def parse_input_params(description_param: str, logical_date: str) -> Dict[str, Any]:
    """Parse input parameters and prepare compilation configuration."""
    compilation_config = {
        "git_commitish": "full-version",
        "params": {
            "description_param": description_param,
            "logical_date": logical_date
        }
    }
    return compilation_config

@task
def create_compilation_result(compilation_result: Dict[str, Any]) -> str:
    """Create Dataform compilation result with dynamic parameters."""
    client = dataform_v1beta1.DataformClient()
    parent = f"projects/whejna-modelling-sandbox/locations/europe-west3/repositories/training-repo"
    
    request = dataform_v1beta1.CreateCompilationResultRequest(
        parent=parent,
        compilation_result=dataform_v1beta1.CompilationResult(
            code_compilation_config=dataform_v1beta1.CompilationResult.CodeCompilationConfig(
                vars=compilation_result["params"]
            ),
            git_commitish=compilation_result["git_commitish"]
        )
    )
    
    response = client.create_compilation_result(request=request)
    return response.name

@task
def create_workflow_invocation(compilation_result_name: str) -> str:
    """Create and trigger Dataform workflow invocation."""
    client = dataform_v1beta1.DataformClient()
    parent = f"projects/whejna-modelling-sandbox/locations/europe-west3/repositories/training-repo"
    
    request = dataform_v1beta1.CreateWorkflowInvocationRequest(
        parent=parent,
        workflow_invocation=dataform_v1beta1.WorkflowInvocation(
            compilation_result=compilation_result_name,
            invocation_config=dataform_v1beta1.WorkflowInvocation.InvocationConfig(
                fully_refresh_incremental_tables_enabled=True
            )
        )
    )
    
    response = client.create_workflow_invocation(request=request)
    return response.name

@task(retries=0, retry_delay_seconds=0)
def is_workflow_invocation_done(workflow_invocation_name: str) -> bool:
    """Monitor Dataform workflow invocation completion status."""
    client = dataform_v1beta1.DataformClient()
    
    while True:
        try:
            invocation = client.get_workflow_invocation(name=workflow_invocation_name)
            state = invocation.state
            
            if state in [dataform_v1beta1.WorkflowInvocation.State.SUCCEEDED, 
                        dataform_v1beta1.WorkflowInvocation.State.FAILED]:
                return state == dataform_v1beta1.WorkflowInvocation.State.SUCCEEDED
            
            time.sleep(30)  # Poll every 30 seconds
            
        except GoogleAPICallError as e:
            print(f"Error checking workflow invocation status: {e}")
            raise

@task
def end():
    """Pipeline completion marker."""
    print("Pipeline completed")

@flow
def data_transformation_pipeline(description_param: str, logical_date: str):
    """Data transformation pipeline using Google Cloud Dataform."""
    start_task = start.submit()
    parsed_params = parse_input_params.submit(description_param, logical_date)
    compilation_result = create_compilation_result.submit(parsed_params)
    workflow_invocation = create_workflow_invocation.submit(compilation_result)
    workflow_done = is_workflow_invocation_done.submit(workflow_invocation)
    end_task = end.submit(wait_for=[workflow_done])

if __name__ == "__main__":
    # Event-driven execution - no fixed schedule
    # For deployment scheduling, use Prefect deployment configuration
    data_transformation_pipeline("example_description", "2023-01-01")