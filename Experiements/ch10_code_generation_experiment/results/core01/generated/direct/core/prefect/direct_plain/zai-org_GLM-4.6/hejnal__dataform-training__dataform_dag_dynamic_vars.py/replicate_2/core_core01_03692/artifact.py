from prefect import flow, task
import time
import requests
from typing import Dict, Any, Optional
import json


@task
def start() -> str:
    """Pipeline start marker"""
    return "started"


@task
def parse_input_params(description_param: str, logical_date: str) -> Dict[str, Any]:
    """Parse input parameters and prepare compilation configuration"""
    compilation_result = {
        "git_commitish": "full-version",
        "description_param": description_param,
        "logical_date": logical_date
    }
    return compilation_result


@task
def create_compilation_result(compilation_result: Dict[str, Any]) -> str:
    """Create Dataform compilation result with dynamic parameters"""
    project_id = "whejna-modelling-sandbox"
    region = "europe-west3"
    repository_id = "training-repo"
    
    # Simulate API call to create compilation result
    compilation_result_name = f"projects/{project_id}/locations/{region}/repositories/{repository_id}/compilationResults/comp-result-{int(time.time())}"
    
    return compilation_result_name


@task
def create_workflow_invocation(compilation_result_name: str) -> str:
    """Create and trigger Dataform workflow invocation"""
    project_id = "whejna-modelling-sandbox"
    region = "europe-west3"
    repository_id = "training-repo"
    
    # Simulate API call to create workflow invocation
    workflow_invocation_name = f"projects/{project_id}/locations/{region}/repositories/{repository_id}/workflowInvocations/workflow-{int(time.time())}"
    
    return workflow_invocation_name


@task
def is_workflow_invocation_done(workflow_invocation_name: str) -> str:
    """Monitor Dataform workflow invocation completion status"""
    project_id = "whejna-modelling-sandbox"
    region = "europe-west3"
    repository_id = "training-repo"
    expected_statuses = ["SUCCEEDED", "FAILED"]
    
    # Poll for workflow completion
    max_attempts = 30
    attempt = 0
    
    while attempt < max_attempts:
        # In a real implementation, this would make an API call to check status
        # For simulation, we'll assume it succeeds after a few attempts
        if attempt >= 5:
            return "SUCCEEDED"
        
        attempt += 1
        time.sleep(2)  # Poll every 2 seconds
    
    return "FAILED"


@task
def end() -> str:
    """Pipeline completion marker"""
    return "completed"


@flow(name="data-transformation-pipeline")
def data_transformation_pipeline(description_param: str = "default", logical_date: str = "2023-01-01"):
    """Data transformation pipeline using Google Cloud Dataform for data processing with parameter parsing, compilation, workflow invocation, and state monitoring"""
    
    # Start the pipeline
    start_task = start.submit()
    
    # Parse input parameters (depends on start)
    parse_params_task = parse_input_params.submit(description_param, logical_date, wait_for=[start_task])
    
    # Create compilation result (depends on parse_input_params)
    compilation_task = create_compilation_result.submit(parse_params_task.result(), wait_for=[parse_params_task])
    
    # Create workflow invocation (depends on create_compilation_result)
    workflow_task = create_workflow_invocation.submit(compilation_task.result(), wait_for=[compilation_task])
    
    # Monitor workflow completion (depends on create_workflow_invocation)
    monitor_task = is_workflow_invocation_done.submit(workflow_task.result(), wait_for=[workflow_task])
    
    # End the pipeline (depends on is_workflow_invocation_done)
    end_task = end.submit(wait_for=[monitor_task])
    
    # Return the final status
    return monitor_task.result()


if __name__ == "__main__":
    # For local execution
    # Note: For event-driven scheduling, configure deployment with appropriate triggers
    data_transformation_pipeline()