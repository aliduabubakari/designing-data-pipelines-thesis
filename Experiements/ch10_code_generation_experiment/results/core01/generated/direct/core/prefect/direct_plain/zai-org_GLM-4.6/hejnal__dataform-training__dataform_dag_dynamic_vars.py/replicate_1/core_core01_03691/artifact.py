import time
from typing import Dict, Any, Optional
from prefect import flow, task


@task
def start() -> Dict[str, Any]:
    """Pipeline start marker."""
    return {"status": "started"}


@task
def parse_input_params(
    description_param: str, logical_date: str, git_commitish: str = "full-version"
) -> Dict[str, Any]:
    """Parse input parameters and prepare compilation configuration."""
    compilation_result = {
        "description_param": description_param,
        "logical_date": logical_date,
        "git_commitish": git_commitish,
    }
    return {"compilation_result": compilation_result}


@task
def create_compilation_result(
    compilation_result: Dict[str, Any],
    project_id: str = "whejna-modelling-sandbox",
    region: str = "europe-west3",
    repository_id: str = "training-repo",
) -> Dict[str, Any]:
    """Create Dataform compilation result with dynamic parameters."""
    # Simulate creating compilation result in Google Cloud Dataform
    compilation_result_name = f"projects/{project_id}/locations/{region}/repositories/{repository_id}/compilationResults/compilation-{int(time.time())}"
    
    # Update compilation result with metadata
    compilation_result.update({
        "project_id": project_id,
        "region": region,
        "repository_id": repository_id,
        "compilation_result_name": compilation_result_name,
    })
    
    return {"compilation_result_name": compilation_result_name, "compilation_result": compilation_result}


@task
def create_workflow_invocation(
    compilation_result_name: str,
    project_id: str = "whejna-modelling-sandbox",
    region: str = "europe-west3",
    repository_id: str = "training-repo",
    asynchronous: bool = True,
    fully_refresh_incremental_tables_enabled: bool = True,
) -> Dict[str, Any]:
    """Create and trigger Dataform workflow invocation."""
    # Simulate creating workflow invocation in Google Cloud Dataform
    workflow_invocation_name = f"projects/{project_id}/locations/{region}/repositories/{repository_id}/workflowInvocations/invocation-{int(time.time())}"
    
    return {
        "workflow_invocation_name": workflow_invocation_name,
        "compilation_result_name": compilation_result_name,
        "project_id": project_id,
        "region": region,
        "repository_id": repository_id,
        "asynchronous": asynchronous,
        "fully_refresh_incremental_tables_enabled": fully_refresh_incremental_tables_enabled,
    }


@task
def is_workflow_invocation_done(
    workflow_invocation_name: str,
    project_id: str = "whejna-modelling-sandbox",
    region: str = "europe-west3",
    repository_id: str = "training-repo",
    expected_statuses: str = "SUCCEEDED,FAILED",
    max_wait_time: int = 300,
    poll_interval: int = 10,
) -> Dict[str, Any]:
    """Monitor Dataform workflow invocation completion status."""
    expected_status_list = [s.strip() for s in expected_statuses.split(",")]
    start_time = time.time()
    
    while time.time() - start_time < max_wait_time:
        # Simulate checking workflow status
        # In a real implementation, this would query Google Cloud Dataform API
        # For simulation, we'll randomly determine status after some time
        elapsed = time.time() - start_time
        
        if elapsed > 30:  # Simulate workflow completing after 30 seconds
            # Simulate a successful completion
            current_status = "SUCCEEDED"
        else:
            current_status = "RUNNING"
        
        if current_status in expected_status_list:
            return {
                "workflow_invocation_name": workflow_invocation_name,
                "status": current_status,
                "completed": True,
            }
        
        time.sleep(poll_interval)
    
    # Timeout reached
    return {
        "workflow_invocation_name": workflow_invocation_name,
        "status": "TIMEOUT",
        "completed": False,
    }


@task
def end(workflow_status: Dict[str, Any]) -> Dict[str, Any]:
    """Pipeline completion marker."""
    return {"status": "completed", "workflow_status": workflow_status}


@flow(
    name="data-transformation-pipeline",
    description="Data transformation pipeline using Google Cloud Dataform for data processing with parameter parsing, compilation, workflow invocation, and state monitoring"
)
def data_transformation_pipeline(
    description_param: str = "default description",
    logical_date: str = "2023-01-01",
) -> Dict[str, Any]:
    """Execute the data transformation pipeline."""
    # Start pipeline
    start_result = start()
    
    # Parse input parameters
    parsed_params = parse_input_params(
        description_param=description_param,
        logical_date=logical_date,
        git_commitish="full-version"
    )
    
    # Create compilation result
    compilation_result = create_compilation_result(
        compilation_result=parsed_params["compilation_result"]
    )
    
    # Create workflow invocation
    workflow_invocation = create_workflow_invocation(
        compilation_result_name=compilation_result["compilation_result_name"]
    )
    
    # Monitor workflow completion
    workflow_status = is_workflow_invocation_done(
        workflow_invocation_name=workflow_invocation["workflow_invocation_name"]
    )
    
    # End pipeline
    end_result = end(workflow_status=workflow_status)
    
    return end_result


if __name__ == "__main__":
    # For deployment scheduling, configure this flow with an event-driven trigger
    # in Prefect Cloud or your Prefect server deployment
    result = data_transformation_pipeline(
        description_param="Sample data transformation",
        logical_date="2023-12-01"
    )
    print(f"Pipeline result: {result}")