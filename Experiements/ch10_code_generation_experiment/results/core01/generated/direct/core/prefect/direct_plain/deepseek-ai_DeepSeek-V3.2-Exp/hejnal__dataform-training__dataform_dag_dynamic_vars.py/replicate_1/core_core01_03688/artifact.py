from prefect import flow, task
from prefect.tasks import task_input_hash
from typing import Dict, Any, Optional
import time
import subprocess
import requests
from datetime import datetime
import json

# For Google Cloud Dataform API
# In a real implementation, you would use google-cloud-dataform library
# This is a mock implementation for demonstration

@task(cache_key_fn=task_input_hash, retries=0)
def parse_input_params(description_param: str, logical_date: str, git_commitish: str = "full-version") -> Dict[str, Any]:
    """
    Parse input parameters and prepare compilation configuration.
    """
    # In a real implementation, this would parse and validate parameters
    # For demonstration, we create a simple compilation config
    compilation_config = {
        "git_commitish": git_commitish,
        "code_compilation_config": {
            "default_database": "bigquery",
            "default_schema": "dataform",
            "assertion_schema": "dataform_assertions",
            "vars": {
                "description_param": description_param,
                "logical_date": logical_date
            }
        }
    }
    return compilation_config

@task(retries=0)
def create_compilation_result(
    compilation_result: Dict[str, Any],
    project_id: str = "whejna-modelling-sandbox",
    region: str = "europe-west3",
    repository_id: str = "training-repo"
) -> str:
    """
    Create Dataform compilation result with dynamic parameters.
    Returns compilation result name.
    """
    # Mock implementation - in reality would call Dataform API
    # For demonstration, we simulate API call
    print(f"Creating compilation result for project: {project_id}, region: {region}, repo: {repository_id}")
    print(f"Compilation config: {json.dumps(compilation_result, indent=2)}")
    
    # Simulate API response with compilation result name
    compilation_result_name = f"projects/{project_id}/locations/{region}/repositories/{repository_id}/compilationResults/compilation-{int(time.time())}"
    print(f"Created compilation result: {compilation_result_name}")
    
    return compilation_result_name

@task(retries=0)
def create_workflow_invocation(
    compilation_result_name: str,
    project_id: str = "whejna-modelling-sandbox",
    region: str = "europe-west3",
    repository_id: str = "training-repo",
    asynchronous: bool = True,
    fully_refresh_incremental_tables_enabled: bool = True
) -> str:
    """
    Create and trigger Dataform workflow invocation.
    Returns workflow invocation name.
    """
    # Mock implementation - in reality would call Dataform API
    print(f"Creating workflow invocation for compilation: {compilation_result_name}")
    print(f"Parameters - async: {asynchronous}, full refresh: {fully_refresh_incremental_tables_enabled}")
    
    # Simulate API response with workflow invocation name
    workflow_invocation_name = f"projects/{project_id}/locations/{region}/repositories/{repository_id}/workflowInvocations/invocation-{int(time.time())}"
    print(f"Created workflow invocation: {workflow_invocation_name}")
    
    return workflow_invocation_name

@task(retries=0)
def is_workflow_invocation_done(
    workflow_invocation_name: str,
    project_id: str = "whejna-modelling-sandbox",
    region: str = "europe-west3",
    repository_id: str = "training-repo",
    expected_statuses: str = "SUCCEEDED, FAILED"
) -> bool:
    """
    Monitor Dataform workflow invocation completion status using polling.
    """
    # Parse expected statuses
    expected_status_list = [s.strip() for s in expected_statuses.split(",")]
    
    # Mock polling implementation
    max_polls = 10
    poll_interval = 30  # seconds
    
    for i in range(max_polls):
        print(f"Polling workflow invocation {workflow_invocation_name} (attempt {i+1}/{max_polls})")
        
        # Mock API call to check status
        # In reality: dataform.projects.locations.repositories.workflowInvocations.get
        simulated_statuses = ["RUNNING", "RUNNING", "SUCCEEDED", "FAILED", "CANCELLED"]
        current_status = simulated_statuses[min(i, len(simulated_statuses)-1)]
        
        print(f"Current status: {current_status}")
        
        if current_status in expected_status_list:
            if current_status == "SUCCEEDED":
                print("Workflow invocation completed successfully")
                return True
            else:
                raise Exception(f"Workflow invocation failed with status: {current_status}")
        
        if i < max_polls - 1:
            time.sleep(poll_interval)
    
    raise Exception(f"Workflow invocation did not complete within {max_polls * poll_interval} seconds")

@flow(name="data-transformation-pipeline")
def data_transformation_pipeline(
    description_param: str = "default_description",
    logical_date: str = None,
    git_commitish: str = "full-version"
):
    """
    Data transformation pipeline using Google Cloud Dataform for data processing
    with parameter parsing, compilation, workflow invocation, and state monitoring.
    """
    # Set default logical_date to today if not provided
    if logical_date is None:
        logical_date = datetime.now().strftime("%Y-%m-%d")
    
    print("Starting data-transformation-pipeline")
    
    # Step 1: Parse input parameters
    compilation_config = parse_input_params(
        description_param=description_param,
        logical_date=logical_date,
        git_commitish=git_commitish
    )
    
    # Step 2: Create compilation result
    compilation_result_name = create_compilation_result(
        compilation_result=compilation_config,
        project_id="whejna-modelling-sandbox",
        region="europe-west3",
        repository_id="training-repo"
    )
    
    # Step 3: Create workflow invocation
    workflow_invocation_name = create_workflow_invocation(
        compilation_result_name=compilation_result_name,
        project_id="whejna-modelling-sandbox",
        region="europe-west3",
        repository_id="training-repo",
        asynchronous=True,
        fully_refresh_incremental_tables_enabled=True
    )
    
    # Step 4: Monitor workflow invocation completion
    is_workflow_invocation_done(
        workflow_invocation_name=workflow_invocation_name,
        project_id="whejna-modelling-sandbox",
        region="europe-west3",
        repository_id="training-repo",
        expected_statuses="SUCCEEDED, FAILED"
    )
    
    print("Pipeline completed successfully")

if __name__ == "__main__":
    # Event-driven execution - no schedule
    # For deployment scheduling, you would configure this in Prefect Cloud/Server
    data_transformation_pipeline()