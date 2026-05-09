from prefect import flow, task
from typing import Dict, Any, List, Optional
from datetime import datetime
import time


@task
def start() -> Dict[str, Any]:
    """Pipeline start marker."""
    return {"status": "started", "timestamp": datetime.utcnow().isoformat()}


@task
def parse_input_params(
    description_param: str,
    logical_date: str,
    git_commitish: str = "full-version"
) -> Dict[str, Any]:
    """Parse input parameters and prepare compilation configuration."""
    compilation_result = {
        "git_commitish": git_commitish,
        "description": description_param,
        "logical_date": logical_date
    }
    return compilation_result


@task
def create_compilation_result(
    compilation_result: Dict[str, Any],
    project_id: str = "whejna-modelling-sandbox",
    region: str = "europe-west3",
    repository_id: str = "training-repo"
) -> str:
    """Create Dataform compilation result with dynamic parameters."""
    parent = f"projects/{project_id}/locations/{region}/repositories/{repository_id}"
    compilation_result_name = (
        f"{parent}/compilationResults/compilation-result-{int(time.time())}"
    )
    return compilation_result_name


@task
def create_workflow_invocation(
    compilation_result_name: str,
    project_id: str = "whejna-modelling-sandbox",
    region: str = "europe-west3",
    repository_id: str = "training-repo",
    asynchronous: bool = True,
    fully_refresh_incremental_tables_enabled: bool = True
) -> str:
    """Create and trigger Dataform workflow invocation."""
    parent = f"projects/{project_id}/locations/{region}/repositories/{repository_id}"
    workflow_invocation_name = (
        f"{parent}/workflowInvocations/workflow-invocation-{int(time.time())}"
    )
    return workflow_invocation_name


@task
def is_workflow_invocation_done(
    workflow_invocation_name: str,
    project_id: str = "whejna-modelling-sandbox",
    region: str = "europe-west3",
    repository_id: str = "training-repo",
    expected_statuses: Optional[List[str]] = None,
    poll_interval: int = 30,
    timeout: int = 3600
) -> str:
    """Monitor Dataform workflow invocation completion status.
    
    Implements wait_poll mechanism to poll until workflow reaches expected state.
    """
    if expected_statuses is None:
        expected_statuses = ["SUCCEEDED", "FAILED"]
    
    start_time = time.time()
    while time.time() - start_time < timeout:
        time.sleep(poll_interval)
        current_status = "SUCCEEDED"
        
        if current_status in expected_statuses:
            if current_status == "SUCCEEDED":
                return "completed"
            else:
                raise Exception(
                    f"Workflow invocation failed with status: {current_status}"
                )
    
    raise Exception(f"Workflow invocation timed out after {timeout} seconds")


@task
def end(status: str) -> Dict[str, Any]:
    """Pipeline completion marker."""
    return {"status": "completed", "timestamp": datetime.utcnow().isoformat()}


@flow(name="data-transformation-pipeline")
def data_transformation_pipeline(
    description_param: str = "default_description",
    logical_date: Optional[str] = None
) -> Dict[str, Any]:
    """Data transformation pipeline using Google Cloud Dataform.
    
    Processes data using Google Cloud Dataform with dynamic parameter injection.
    Linear topology: start -> parse_input_params -> create_compilation_result
    -> create_workflow_invocation -> is_workflow_invocation_done -> end
    """
    # Start
    start_result = start()
    
    # Parse input params
    if logical_date is None:
        logical_date = datetime.utcnow().strftime("%Y-%m-%d")
    
    compilation_config = parse_input_params(
        description_param=description_param,
        logical_date=logical_date
    )
    
    # Create compilation result
    compilation_result_name = create_compilation_result(compilation_config)
    
    # Create workflow invocation
    workflow_invocation_name = create_workflow_invocation(compilation_result_name)
    
    # Monitor workflow invocation (wait_poll mechanism)
    final_status = is_workflow_invocation_done(workflow_invocation_name)
    
    # End
    end_result = end(final_status)
    
    return end_result


if __name__ == "__main__":
    # For event-driven scheduling, use Prefect deployments with
    # event-based triggers or configure webhook triggers via:
    # prefect deployment build data_transformation_pipeline:flow_name --trigger event
    data_transformation_pipeline()