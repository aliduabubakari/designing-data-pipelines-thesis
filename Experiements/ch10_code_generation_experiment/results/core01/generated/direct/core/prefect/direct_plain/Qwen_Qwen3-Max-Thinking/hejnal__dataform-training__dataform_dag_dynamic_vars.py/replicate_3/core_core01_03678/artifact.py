from prefect import flow, task
import time
from typing import Dict, Any

# Simulated external interaction functions (in real use, these would call GCP APIs)
def call_dataform_create_compilation_result(project_id: str, region: str, repository_id: str, compilation_config: Dict[str, Any]) -> str:
    # Simulate creating a compilation result and returning its name
    return f"projects/{project_id}/locations/{region}/repositories/{repository_id}/compilationResults/compilation-123"

def call_dataform_create_workflow_invocation(project_id: str, region: str, repository_id: str, compilation_result: str, fully_refresh: bool) -> str:
    # Simulate creating a workflow invocation and returning its name
    return f"projects/{project_id}/locations/{region}/repositories/{repository_id}/workflowInvocations/invocation-456"

def call_dataform_get_workflow_invocation_status(project_id: str, region: str, repository_id: str, workflow_invocation_name: str) -> str:
    # Simulate polling the status; in reality, this would call the GCP API
    # For demo, we'll just return "SUCCEEDED" after a couple of tries
    # In real code, this would check actual status
    return "SUCCEEDED"

@task
def parse_input_params(description_param: str, logical_date: str) -> Dict[str, Any]:
    # Prepare compilation configuration using input parameters
    return {
        "description": description_param,
        "logical_date": logical_date,
        "git_commitish": "full-version"
    }

@task
def create_compilation_result(compilation_config: Dict[str, Any]) -> str:
    project_id = "whejna-modelling-sandbox"
    region = "europe-west3"
    repository_id = "training-repo"
    compilation_result_name = call_dataform_create_compilation_result(
        project_id=project_id,
        region=region,
        repository_id=repository_id,
        compilation_config=compilation_config
    )
    return compilation_result_name

@task
def create_workflow_invocation(compilation_result_name: str) -> str:
    project_id = "whejna-modelling-sandbox"
    region = "europe-west3"
    repository_id = "training-repo"
    workflow_invocation_name = call_dataform_create_workflow_invocation(
        project_id=project_id,
        region=region,
        repository_id=repository_id,
        compilation_result=compilation_result_name,
        fully_refresh=True
    )
    return workflow_invocation_name

@task
def is_workflow_invocation_done(workflow_invocation_name: str) -> str:
    project_id = "whejna-modelling-sandbox"
    region = "europe-west3"
    repository_id = "training-repo"
    expected_statuses = {"SUCCEEDED", "FAILED"}
    
    while True:
        status = call_dataform_get_workflow_invocation_status(
            project_id=project_id,
            region=region,
            repository_id=repository_id,
            workflow_invocation_name=workflow_invocation_name
        )
        if status in expected_statuses:
            return status
        time.sleep(30)  # Poll every 30 seconds

@flow
def data_transformation_pipeline(description_param: str = "default description", logical_date: str = "2023-01-01"):
    # Start
    parsed_params = parse_input_params(description_param, logical_date)
    compilation_result_name = create_compilation_result(parsed_params)
    workflow_invocation_name = create_workflow_invocation(compilation_result_name)
    final_status = is_workflow_invocation_done(workflow_invocation_name)
    
    # End
    return final_status

if __name__ == '__main__':
    # For local execution
    data_transformation_pipeline()

# Note: For event-driven scheduling in production, deploy this flow and trigger via Prefect Cloud/Server events or external webhook.
# This flow is not scheduled on a time-based cron; it is intended to be triggered by an external event.