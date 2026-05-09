from prefect import flow, task
import time
import logging

# Configure logging
logger = logging.getLogger(__name__)

@task
def parse_input_params(description_param: str, logical_date: str, git_commitish: str = "full-version"):
    """Parse input parameters and prepare compilation configuration."""
    logger.info(f"Parsing params: {description_param}, {logical_date}, {git_commitish}")
    # Simulating the preparation of a compilation result configuration
    compilation_result_config = {
        "description": description_param,
        "logical_date": logical_date,
        "git_commitish": git_commitish
    }
    return compilation_result_config

@task
def create_compilation_result(compilation_config: dict, project_id: str, region: str, repository_id: str):
    """Create Dataform compilation result with dynamic parameters."""
    logger.info(f"Creating compilation result in {project_id}/{repository_id} ({region})")
    # In a real scenario, this would call the Google Cloud Dataform API
    # Mocking the return of a compilation result name
    compilation_result_name = f"projects/{project_id}/locations/{region}/repositories/{repository_id}/compilationResults/mock-res-123"
    return compilation_result_name

@task
def create_workflow_invocation(compilation_result_name: str, project_id: str, region: str, repository_id: str, 
                               asynchronous: bool = True, fully_refresh_incremental_tables_enabled: bool = True):
    """Create and trigger Dataform workflow invocation."""
    logger.info(f"Triggering workflow invocation for {compilation_result_name}")
    # In a real scenario, this would call the Google Cloud Dataform API
    # Mocking the return of a workflow invocation name
    workflow_invocation_name = f"projects/{project_id}/locations/{region}/repositories/{repository_id}/workflowInvocations/mock-inv-456"
    return workflow_invocation_name

@task
def is_workflow_invocation_done(workflow_invocation_name: str, project_id: str, region: str, repository_id: str, expected_statuses: list):
    """Monitor Dataform workflow invocation completion status (Wait/Poll mechanism)."""
    logger.info(f"Polling status for {workflow_invocation_name}...")
    
    # Simulation of a polling loop
    max_attempts = 10
    attempt = 0
    while attempt < max_attempts:
        attempt += 1
        # Mocking an API call to check status
        # In reality: status = dataform_client.get_workflow_invocation(workflow_invocation_name).state
        current_status = "SUCCEEDED" if attempt == 3 else "RUNNING"
        
        if current_status in expected_statuses:
            logger.info(f"Workflow reached terminal state: {current_status}")
            if current_status == "FAILED":
                raise RuntimeError(f"Dataform workflow failed with status: {current_status}")
            return True
        
        logger.info(f"Workflow still running... (Attempt {attempt}/{max_attempts})")
        time.sleep(5) # Poll interval
        
    raise TimeoutError("Workflow invocation timed out before reaching expected status.")

@flow(name="data-transformation-pipeline")
def dataform_dag_dynamic_vars(description_param: str = "Default Description", logical_date: str = "2023-01-01"):
    """
    Data transformation pipeline using Google Cloud Dataform.
    Scheduling: This flow is event_driven. To schedule in Prefect, 
    use a Deployment with a schedule or trigger via API/Webhook.
    """
    # Constants
    PROJECT_ID = "whejna-modelling-sandbox"
    REGION = "europe-west3"
    REPOSITORY_ID = "training-repo"
    GIT_COMMITISH = "full-version"
    EXPECTED_STATUSES = ["SUCCEEDED", "FAILED"]

    # 1. Parse Input Params
    compilation_config = parse_input_params(
        description_param=description_param, 
        logical_date=logical_date, 
        git_commitish=GIT_COMMITISH
    )

    # 2. Create Compilation Result
    compilation_result_name = create_compilation_result(
        compilation_config=compilation_config,
        project_id=PROJECT_ID,
        region=REGION,
        repository_id=REPOSITORY_ID
    )

    # 3. Create Workflow Invocation
    workflow_invocation_name = create_workflow_invocation(
        compilation_result_name=compilation_result_name,
        project_id=PROJECT_ID,
        region=REGION,
        repository_id=REPOSITORY_ID,
        asynchronous=True,
        fully_refresh_incremental_tables_enabled=True
    )

    # 4. Wait/Poll for completion
    is_workflow_invocation_done(
        workflow_invocation_name=workflow_invocation_name,
        project_id=PROJECT_ID,
        region=REGION,
        repository_id=REPOSITORY_ID,
        expected_statuses=EXPECTED_STATUSES
    )

if __name__ == "__main__":
    # Local execution
    dataform_dag_dynamic_vars(
        description_param="Training run for dynamic variables",
        logical_date="2023-10-27T00:00:00Z"
    )