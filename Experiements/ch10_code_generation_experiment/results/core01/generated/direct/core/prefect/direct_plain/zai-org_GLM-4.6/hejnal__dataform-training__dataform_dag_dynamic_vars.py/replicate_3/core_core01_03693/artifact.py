from prefect import flow, task
import time
from typing import Dict, Any, Optional


@task
def start() -> Dict[str, Any]:
    """Pipeline start marker."""
    return {"status": "started"}


@task
def parse_input_params(
    description_param: str, logical_date: str
) -> Dict[str, Any]:
    """Parse input parameters and prepare compilation configuration."""
    compilation_result = {
        "git_commitish": "full-version",
        "description_param": description_param,
        "logical_date": logical_date,
    }
    return {"compilation_result": compilation_result}


@task
def create_compilation_result(
    compilation_result: Dict[str, Any]
) -> Dict[str, Any]:
    """Create Dataform compilation result with dynamic parameters."""
    compilation_result_name = f"compilation-{int(time.time())}"
    config = {
        "project_id": "whejna-modelling-sandbox",
        "region": "europe-west3",
        "repository_id": "training-repo",
        "compilation_result_name": compilation_result_name,
        "compilation_result": compilation_result,
    }
    return {"compilation_result_name": compilation_result_name, "config": config}


@task
def create_workflow_invocation(
    compilation_result_name: str
) -> Dict[str, Any]:
    """Create and trigger Dataform workflow invocation."""
    workflow_invocation_name = f"workflow-{int(time.time())}"
    config = {
        "project_id": "whejna-modelling-sandbox",
        "region": "europe-west3",
        "repository_id": "training-repo",
        "asynchronous": True,
        "fully_refresh_incremental_tables_enabled": True,
        "workflow_invocation_name": workflow_invocation_name,
        "compilation_result_name": compilation_result_name,
    }
    return {"workflow_invocation_name": workflow_invocation_name, "config": config}


@task
def is_workflow_invocation_done(
    workflow_invocation_name: str
) -> Dict[str, Any]:
    """Monitor Dataform workflow invocation completion status."""
    max_attempts = 60
    attempt = 0
    expected_statuses = ["SUCCEEDED", "FAILED"]
    
    while attempt < max_attempts:
        # Simulate checking workflow status
        # In real implementation, this would query Google Cloud Dataform API
        time.sleep(5)  # Polling interval
        attempt += 1
        
        # Simulate workflow completion after some attempts
        if attempt >= 10:
            status = "SUCCEEDED"
            break
        else:
            status = "RUNNING"
    
    if status not in expected_statuses:
        raise RuntimeError(f"Workflow failed with status: {status}")
    
    return {
        "workflow_invocation_name": workflow_invocation_name,
        "status": status,
        "attempts": attempt,
    }


@task
def end(workflow_result: Dict[str, Any]) -> Dict[str, Any]:
    """Pipeline completion marker."""
    return {"status": "completed", "workflow_result": workflow_result}


@flow(name="data-transformation-pipeline")
def data_transformation_pipeline(
    description_param: str = "default_description", logical_date: str = "2023-01-01"
) -> Dict[str, Any]:
    """
    Data transformation pipeline using Google Cloud Dataform for data processing
    with parameter parsing, compilation, workflow invocation, and state monitoring.
    
    Note: This flow is event-driven and should be deployed with appropriate triggers.
    """
    # Start pipeline
    start_result = start.submit()
    
    # Parse input parameters
    parsed_params = parse_input_params.submit(
        description_param, logical_date, wait_for=[start_result]
    )
    
    # Create compilation result
    compilation = create_compilation_result.submit(
        parsed_params.result()["compilation_result"], wait_for=[parsed_params]
    )
    
    # Create and trigger workflow invocation
    workflow_invocation = create_workflow_invocation.submit(
        compilation.result()["compilation_result_name"], wait_for=[compilation]
    )
    
    # Monitor workflow completion
    workflow_status = is_workflow_invocation_done.submit(
        workflow_invocation.result()["workflow_invocation_name"],
        wait_for=[workflow_invocation],
    )
    
    # End pipeline
    end_result = end.submit(workflow_status.result(), wait_for=[workflow_status])
    
    return end_result.result()


if __name__ == "__main__":
    data_transformation_pipeline()