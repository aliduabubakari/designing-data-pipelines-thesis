from prefect import flow, task
import time
from typing import Dict, Any

# Simulated Dataform client functions (in real use, these would use Google Cloud SDK or API calls)
def dataform_create_compilation_result(project_id: str, region: str, repository_id: str, git_commitish: str, params: Dict[str, Any]) -> str:
    # Simulate creating a compilation result and returning its name
    return f"projects/{project_id}/locations/{region}/repositories/{repository_id}/compilationResults/comp-123"

def dataform_create_workflow_invocation(project_id: str, region: str, repository_id: str, compilation_result: str, fully_refresh_incremental_tables_enabled: bool) -> str:
    # Simulate creating a workflow invocation and returning its name
    return f"projects/{project_id}/locations/{region}/repositories/{repository_id}/workflowInvocations/wf-456"

def dataform_get_workflow_invocation_status(project_id: str, region: str, repository_id: str, workflow_invocation_name: str) -> str:
    # Simulate polling the status; in reality, this would call the Dataform API
    # For demo purposes, we'll just return "SUCCEEDED" after a short wait
    time.sleep(2)
    return "SUCCEEDED"

@task
def parse_input_params(description_param: str, logical_date: str) -> Dict[str, Any]:
    # Prepare compilation configuration with dynamic parameters
    return {
        "description_param": description_param,
        "logical_date": logical_date,
        "git_commitish": "full-version"
    }

@task
def create_compilation_result(compilation_config: Dict[str, Any]) -> str:
    project_id = "whejna-modelling-sandbox"
    region = "europe-west3"
    repository_id = "training-repo"
    git_commitish = compilation_config["git_commitish"]
    return dataform_create_compilation_result(project_id, region, repository_id, git_commitish, compilation_config)

@task
def create_workflow_invocation(compilation_result_name: str) -> str:
    project_id = "whejna-modelling-sandbox"
    region = "europe-west3"
    repository_id = "training-repo"
    return dataform_create_workflow_invocation(
        project_id=project_id,
        region=region,
        repository_id=repository_id,
        compilation_result=compilation_result_name,
        fully_refresh_incremental_tables_enabled=True
    )

@task
def is_workflow_invocation_done(workflow_invocation_name: str) -> str:
    project_id = "whejna-modelling-sandbox"
    region = "europe-west3"
    repository_id = "training-repo"
    expected_statuses = {"SUCCEEDED", "FAILED"}
    
    while True:
        status = dataform_get_workflow_invocation_status(project_id, region, repository_id, workflow_invocation_name)
        if status in expected_statuses:
            if status == "FAILED":
                raise RuntimeError(f"Workflow invocation failed: {workflow_invocation_name}")
            return status
        time.sleep(10)  # Poll every 10 seconds

@flow
def data_transformation_pipeline(description_param: str = "default description", logical_date: str = "2023-01-01"):
    # Start
    parsed_params = parse_input_params(description_param, logical_date)
    compilation_result_name = create_compilation_result(parsed_params)
    workflow_invocation_name = create_workflow_invocation(compilation_result_name)
    is_workflow_invocation_done(workflow_invocation_name)
    # End

# Note: This pipeline is event-driven and not scheduled. For scheduled runs, deploy with a trigger-based deployment.
if __name__ == "__main__":
    data_transformation_pipeline()