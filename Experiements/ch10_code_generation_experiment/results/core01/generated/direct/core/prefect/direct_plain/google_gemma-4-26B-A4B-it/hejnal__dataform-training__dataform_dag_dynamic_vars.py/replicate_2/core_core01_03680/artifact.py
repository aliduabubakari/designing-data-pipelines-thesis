from prefect import flow, task
import time
import logging

# Configure logging
logger = logging.getLogger(__name__)

@task
def parse_input_params(description_param: str, logical_date: str, git_commitish: str = "full-version"):
    """
    Parse input parameters and prepare compilation configuration.
    """
    logger.info(f"Parsing input params: description={description_param}, date={logical_date}, commitish={git_commitish}")
    # In a real scenario, this would return a config object or dict
    compilation_config = {
        "description": description_param,
        "logical_date": logical_date,
        "git_commitish": git_commitish
    }
    return compilation_config

@task
def create_compilation_result(compilation_config: dict, project_id: str, region: str, repository_id: str):
    """
    Create Dataform compilation result with dynamic parameters.
    """
    logger.info(f"Creating compilation result in {project_id}/{region}/{repository_id} with config {compilation_config}")
    # Simulating API call to Google Cloud Dataform
    compilation_result_name = f"compilation_res_{int(time.time())}"
    return compilation_result_name

@task
def create_workflow_invocation(compilation_result_name: str, project_id: str, region: str, repository_id: str, asynchronous: bool = True, fully_refresh_incremental_tables_enabled: bool = True):
    """
    Create and trigger Dataform workflow invocation.
    """
    logger.info(f"Triggering workflow invocation for {compilation_result_name} (async={asynchronous})")
    # Simulating API call to trigger workflow
    workflow_invocation_name = f"invocation_{int(time.time())}"
    return workflow_invocation_name

@task
def is_workflow_invocation_done(workflow_invocation_name: str, project_id: str, region: str, repository_id: str, expected_statuses: list):
    """
    Monitor Dataform workflow invocation completion status using a polling mechanism.
    """
    logger.info(f"Polling status for invocation: {workflow_invocation_name}")
    
    # Simulation of a polling loop
    max_attempts = 10
    attempt = 0
    while attempt < max_attempts:
        attempt += 1
        # Simulate checking status via API
        # In reality, this would be an HTTP request to the Dataform API
        current_status = "SUCCEEDED" if attempt >= 3 else "RUNNING"
        
        logger.info(f"Attempt {attempt}: Status is {current_status}")
        
        if current_status in expected_statuses:
            logger.info(f"Workflow invocation {workflow_invocation_name} reached terminal state: {current_status}")
            return current_status
        
        time.sleep(2)  # Wait before polling again
    
    raise TimeoutError(f"Workflow invocation {workflow_invocation_name} did not reach expected status in time.")

@flow(name="data-transformation-pipeline")
def data_transformation_pipeline(description_param: str, logical_date: str):
    """
    Data transformation pipeline using Google Cloud Dataform for data processing.
    """
    # Constants derived from pipeline description
    PROJECT_ID = "whejna-modelling-sandbox"
    REGION = "europe-west3"
    REPOSITORY_ID = "training-repo"
    EXPECTED_STATUSES = ["SUCCEEDED", "FAILED"]

    # 1. Start (Implicit in flow entry)
    
    # 2. Parse Input Params
    compilation_config = parse_input_params(
        description_param=description_param, 
        logical_date=logical_date, 
        git_commitish="full-version"
    )

    # 3. Create Compilation Result
    compilation_result_name = create_compilation_result(
        compilation_config=compilation_config,
        project_id=PROJECT_ID,
        region=REGION,
        repository_id=REPOSITORY_ID
    )

    # 4. Create Workflow Invocation
    workflow_invocation_name = create_workflow_invocation(
        compilation_result_name=compilation_result_name,
        project_id=PROJECT_ID,
        region=REGION,
        repository_id=REPOSITORY_ID,
        asynchronous=True,
        fully_refresh_incremental_tables_enabled=True
    )

    # 5. Wait/Poll for completion
    final_status = is_workflow_invocation_done(
        workflow_invocation_name=workflow_invocation_name,
        project_id=PROJECT_ID,
        region=REGION,
        repository_id=REPOSITORY_ID,
        expected_statuses=EXPECTED_STATUSES
    )

    if final_status == "FAILED":
        raise RuntimeError(f"Dataform workflow invocation failed with status: {final_status}")

    # 6. End (Implicit in flow exit)
    return f"Pipeline completed successfully with status: {final_status}"

if __name__ == "__main__":
    # Note: This pipeline is described as 'event_driven'. 
    # In a production Prefect environment, this would be deployed as a 
    # deployment with an event-based trigger or a webhook.
    data_transformation_pipeline(
        description_param="training_run_001",
        logical_date="2023-10-27"
    )