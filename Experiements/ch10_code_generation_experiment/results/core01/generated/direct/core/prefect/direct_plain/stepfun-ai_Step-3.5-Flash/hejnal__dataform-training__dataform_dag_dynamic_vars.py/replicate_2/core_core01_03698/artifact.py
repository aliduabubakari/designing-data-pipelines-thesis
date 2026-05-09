from prefect import flow, task
import time
from google.cloud import dataform_v1beta1
from google.api_core.exceptions import GoogleAPICallError
from typing import Dict, Any, List


@task
def parse_input_params(description_param: str, logical_date: str, git_commitish: str = "full-version") -> Dict[str, Any]:
    """Parse input parameters and prepare compilation configuration."""
    compilation_config = {
        "git_commitish": git_commitish,
        "description_param": description_param,
        "logical_date": logical_date
    }
    return compilation_config


@task
def create_compilation_result(
    compilation_config: Dict[str, Any],
    project_id: str,
    region: str,
    repository_id: str
) -> str:
    """Create Dataform compilation result with dynamic parameters."""
    client = dataform_v1beta1.DataformClient()
    
    parent = f"projects/{project_id}/locations/{region}/repositories/{repository_id}"
    
    compilation_result = {
        "git_commitish": compilation_config["git_commitish"],
        "code_compilation_config": {
            "vars": {
                "description_param": compilation_config["description_param"],
                "logical_date": compilation_config["logical_date"]
            }
        }
    }
    
    try:
        response = client.create_compilation_result(
            parent=parent,
            compilation_result=compilation_result
        )
        return response.name
    except GoogleAPICallError as e:
        raise Exception(f"Failed to create compilation result: {e}")


@task
def create_workflow_invocation(
    compilation_result_name: str,
    project_id: str,
    region: str,
    repository_id: str,
    asynchronous: bool = True,
    fully_refresh_incremental_tables_enabled: bool = True
) -> str:
    """Create and trigger Dataform workflow invocation."""
    client = dataform_v1beta1.DataformClient()
    
    parent = f"projects/{project_id}/locations/{region}/repositories/{repository_id}"
    
    workflow_invocation = {
        "compilation_result": compilation_result_name,
        "async": asynchronous,
        "fully_refresh_incremental_tables_enabled": fully_refresh_incremental_tables_enabled
    }
    
    try:
        response = client.create_workflow_invocation(
            parent=parent,
            workflow_invocation=workflow_invocation
        )
        return response.name
    except GoogleAPICallError as e:
        raise Exception(f"Failed to create workflow invocation: {e}")


@task
def is_workflow_invocation_done(
    workflow_invocation_name: str,
    project_id: str,
    region: str,
    repository_id: str,
    expected_statuses: List[str] = None,
    max_attempts: int = 60,
    sleep_interval: int = 10
) -> str:
    """Monitor Dataform workflow invocation completion status."""
    if expected_statuses is None:
        expected_statuses = ["SUCCEEDED", "FAILED"]
    
    client = dataform_v1beta1.DataformClient()
    
    for attempt in range(max_attempts):
        try:
            workflow_invocation = client.get_workflow_invocation(
                name=workflow_invocation_name
            )
            state = workflow_invocation.state.name
            
            if state in expected_statuses:
                return state
            
            time.sleep(sleep_interval)
            
        except GoogleAPICallError as e:
            raise Exception(f"Failed to get workflow invocation status: {e}")
    
    raise Exception(f"Workflow invocation did not reach expected status after {max_attempts} attempts")


@flow(name="data-transformation-pipeline")
def data_transformation_pipeline(
    description_param: str,
    logical_date: str,
    git_commitish: str = "full-version"
) -> str:
    """
    Data transformation pipeline using Google Cloud Dataform.
    
    Note: For deployment scheduling, this flow can be scheduled with Prefect deployments
    using event-driven triggers (e.g., based on file arrival or external events).
    Catchup/backfill should be disabled as per requirements.
    """
    # Dataform configuration constants
    PROJECT_ID = "whejna-modelling-sandbox"
    REGION = "europe-west3"
    REPOSITORY_ID = "training-repo"
    
    # Pipeline execution
    print("Starting data transformation pipeline")
    
    compilation_config = parse_input_params(
        description_param=description_param,
        logical_date=logical_date,
        git_commitish=git_commitish
    )
    
    compilation_result_name = create_compilation_result(
        compilation_config=compilation_config,
        project_id=PROJECT_ID,
        region=REGION,
        repository_id=REPOSITORY_ID
    )
    
    workflow_invocation_name = create_workflow_invocation(
        compilation_result_name=compilation_result_name,
        project_id=PROJECT_ID,
        region=REGION,
        repository_id=REPOSITORY_ID,
        asynchronous=True,
        fully_refresh_incremental_tables_enabled=True
    )
    
    final_state = is_workflow_invocation_done(
        workflow_invocation_name=workflow_invocation_name,
        project_id=PROJECT_ID,
        region=REGION,
        repository_id=REPOSITORY_ID,
        expected_statuses=["SUCCEEDED", "FAILED"]
    )
    
    if final_state == "FAILED":
        raise Exception("Dataform workflow invocation failed")
    
    print("Pipeline completed successfully")
    return final_state


if __name__ == "__main__":
    # Example execution with sample parameters
    data_transformation_pipeline(
        description_param="sample_description",
        logical_date="2024-01-15"
    )