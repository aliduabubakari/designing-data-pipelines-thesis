import time
import logging
from typing import Dict, Any
from prefect import flow, task

# Configure logging
logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)

@task
def parse_input_params(description_param: str, logical_date: str, git_commitish: str = "full-version") -> Dict[str, Any]:
    """Parse input parameters and prepare compilation configuration."""
    logger.info(f"Parsing params: description={description_param}, date={logical_date}, commit={git_commitish}")
    # Simulating the preparation of a compilation result configuration
    return {
        "compilation_config": {
            "git_commitish": git_commitish,
            "description": description_param,
            "logical_date": logical_date
        }
    }

@task
def create_compilation_result(
    compilation_params: Dict[str, Any], 
    project_id: str = "whejna-modelling-sandbox", 
    region: str = "europe-west3", 
    repository_id: str = "training-repo"
) -> str:
    """Create Dataform compilation result with dynamic parameters."""
    logger.info(f"Creating compilation result in {project_id}/{repository_id}...")
    # In a real scenario, this would call the Google Cloud Dataform API
    compilation_result_name = f"projects/{project_id}/locations/{region}/repositories/{repository_id}/compilationResults/cr-12345"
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
    logger.info(f"Triggering workflow invocation for {compilation_result_name}...")
    # In a real scenario, this would call the Google Cloud Dataform API
    workflow_invocation_name = f"projects/{project_id}/locations/{region}/repositories/{repository_id}/workflowInvocations/wi-67890"
    return workflow_invocation_name

@task
def is_workflow_invocation_done(
    workflow_invocation_name: str, 
    project_id: str = "whejna-modelling-sandbox", 
    region: str = "europe-west3", 
    repository_id: str = "training-repo", 
    expected_statuses: str = "SUCCEEDED, FAILED"
) -> bool:
    """Monitor Dataform workflow invocation completion status (wait_poll)."""
    statuses = [s.strip() for s in expected_statuses.split(",")]
    logger.info(f"Polling status for {workflow_invocation_name}...")
    
    # Simulation of a polling loop
    max_attempts = 10
    for attempt in range(max_attempts):
        logger.info(f"Polling attempt {attempt + 1}/{max_attempts}...")
        # Simulate API call to check status
        # In reality: status = dataform_client.get_workflow_invocation(workflow_invocation_name).state
        current_status = "SUCCEEDED" if attempt == 2 else "RUNNING"
        
        if current_status in statuses:
            logger.info(f"Workflow reached terminal state: {current_status}")
            if current_status == "FAILED":
                raise RuntimeError(f"Dataform workflow failed with status: {current_status}")
            return True
        
        time.sleep(5) # Poll interval
        
    raise TimeoutError("Workflow invocation did not complete within the expected time.")

@flow(name="data-transformation-pipeline")
def dataform_training_flow(description_param: str = "Default Description", logical_date: str = "2023-01-01"):
    """
    Orchestration flow for Google Cloud Dataform data processing.
    Scheduling: This flow is event-driven. For deployment, use prefect deployment 
    with a trigger or a webhook.
    """
    # 1. Parse input parameters
    compilation_result_params = parse_input_params(
        description_param=description_param, 
        logical_date=logical_date
    )
    
    # 2. Create compilation result
    compilation_result_name = create_compilation_result(
        compilation_params=compilation_result_params
    )
    
    # 3. Create workflow invocation
    workflow_invocation_name = create_workflow_invocation(
        compilation_result_name=compilation_result_name
    )
    
    # 4. Wait/Poll for completion
    is_workflow_invocation_done(
        workflow_invocation_name=workflow_invocation_name
    )
    
    logger.info("Pipeline completed successfully.")

if __name__ == "__main__":
    # Local execution
    dataform_training_flow(
        description_param="Training run for dynamic vars", 
        logical_date="2023-10-27"
    )