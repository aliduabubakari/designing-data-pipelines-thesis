from prefect import flow, task
import time
from typing import Dict, Any

# Simulated external service interaction for Google Cloud Dataform
# In real usage, you would use google-cloud-dataform or REST API calls

@task
def parse_input_params(description_param: str, logical_date: str) -> Dict[str, Any]:
    """Parse input parameters and prepare compilation configuration."""
    return {
        "git_commitish": "full-version",
        "description_param": description_param,
        "logical_date": logical_date
    }

@task
def create_compilation_result(compilation_config: Dict[str, Any]) -> str:
    """Create Dataform compilation result with dynamic parameters."""
    project_id = "whejna-modelling-sandbox"
    region = "europe-west3"
    repository_id = "training-repo"
    
    # Simulate compilation result name
    compilation_result_name = (
        f"projects/{project_id}/locations/{region}/"
        f"repositories/{repository_id}/compilationResults/compilation-{int(time.time())}"
    )
    return compilation_result_name

@task
def create_workflow_invocation(compilation_result_name: str) -> str:
    """Create and trigger Dataform workflow invocation."""
    project_id = "whejna-modelling-sandbox"
    region = "europe-west3"
    repository_id = "training-repo"
    
    # Simulate workflow invocation name
    workflow_invocation_name = (
        f"projects/{project_id}/locations/{region}/"
        f"repositories/{repository_id}/workflowInvocations/invocation-{int(time.time())}"
    )
    return workflow_invocation_name

@task
def is_workflow_invocation_done(workflow_invocation_name: str) -> bool:
    """Monitor Dataform workflow invocation completion status."""
    project_id = "whejna-modelling-sandbox"
    region = "europe-west3"
    repository_id = "training-repo"
    expected_statuses = {"SUCCEEDED", "FAILED"}
    
    # Simulate polling loop
    max_attempts = 10
    attempt = 0
    while attempt < max_attempts:
        # In real implementation, query GCP Dataform API for status
        # Here we simulate success on last attempt
        if attempt == max_attempts - 1:
            status = "SUCCEEDED"
        else:
            status = "RUNNING"
        
        if status in expected_statuses:
            if status == "FAILED":
                raise RuntimeError(f"Workflow invocation {workflow_invocation_name} failed")
            return True
        
        time.sleep(5)  # Wait 5 seconds between polls
        attempt += 1
    
    raise TimeoutError(f"Workflow invocation {workflow_invocation_name} did not complete in time")

@flow
def data_transformation_pipeline(description_param: str = "default", logical_date: str = "2023-01-01"):
    """Data transformation pipeline using Google Cloud Dataform."""
    # Start
    parsed_params = parse_input_params(description_param, logical_date)
    compilation_result_name = create_compilation_result(parsed_params)
    workflow_invocation_name = create_workflow_invocation(compilation_result_name)
    is_workflow_invocation_done(workflow_invocation_name)
    # End

if __name__ == "__main__":
    # For local execution
    data_transformation_pipeline()

# Note: For scheduling, deploy this flow with an event-driven trigger
# using Prefect Cloud/Server automation or external event system.
# Catchup/backfill is disabled as per pipeline specification.