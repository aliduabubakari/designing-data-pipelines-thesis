from prefect import flow, task
import requests
import google.auth
from google.auth.transport.requests import Request
import time
import logging

logger = logging.getLogger(__name__)

def get_access_token():
    """Get access token using Google Application Default Credentials"""
    credentials, _ = google.auth.default()
    credentials.refresh(Request())
    return credentials.token

@task
def parse_input_params(description_param, logical_date, git_commitish='full-version'):
    """
    Parse input parameters and prepare compilation configuration.
    
    Args:
        description_param: Parameter description
        logical_date: Logical date for processing
        git_commitish: Git commit/branch to use (default: full-version)
    
    Returns:
        dict: Compilation configuration
    """
    logger.info(f"Parsing input params: description={description_param}, logical_date={logical_date}")
    compilation_config = {
        "gitCommitish": git_commitish,
        "description": description_param,
        "logicalDate": logical_date
    }
    return compilation_config

@task
def create_compilation_result(compilation_config, project_id='whejna-modelling-sandbox', 
                              region='europe-west3', repository_id='training-repo'):
    """
    Create Dataform compilation result with dynamic parameters.
    
    Args:
        compilation_config: Compilation configuration from parse_input_params
        project_id: GCP project ID
        region: GCP region
        repository_id: Dataform repository ID
    
    Returns:
        str: Compilation result name (resource name)
    """
    logger.info(f"Creating compilation result in {project_id}/{region}/{repository_id}")
    
    base_url = f"https://dataform.googleapis.com/v1beta1/projects/{project_id}/locations/{region}/repositories/{repository_id}"
    endpoint = f"{base_url}/compilationResults"
    
    token = get_access_token()
    headers = {
        "Authorization": f"Bearer {token}",
        "Content-Type": "application/json"
    }
    
    response = requests.post(endpoint, json=compilation_config, headers=headers)
    response.raise_for_status()
    
    compilation_result = response.json()
    compilation_result_name = compilation_result.get("name")
    logger.info(f"Created compilation result: {compilation_result_name}")
    return compilation_result_name

@task
def create_workflow_invocation(compilation_result_name, project_id='whejna-modelling-sandbox',
                               region='europe-west3', repository_id='training-repo',
                               asynchronous=True, fully_refresh_incremental_tables_enabled=True):
    """
    Create and trigger Dataform workflow invocation.
    
    Args:
        compilation_result_name: Compilation result resource name
        project_id: GCP project ID
        region: GCP region
        repository_id: Dataform repository ID
        asynchronous: Whether to run asynchronously
        fully_refresh_incremental_tables_enabled: Whether to fully refresh incremental tables
    
    Returns:
        str: Workflow invocation name (resource name)
    """
    logger.info(f"Creating workflow invocation for compilation: {compilation_result_name}")
    
    base_url = f"https://dataform.googleapis.com/v1beta1/projects/{project_id}/locations/{region}/repositories/{repository_id}"
    endpoint = f"{base_url}/workflowInvocations"
    
    token = get_access_token()
    headers = {
        "Authorization": f"Bearer {token}",
        "Content-Type": "application/json"
    }
    
    body = {
        "compilationResult": compilation_result_name,
        "async": asynchronous,
        "fullyRefreshIncrementalTablesEnabled": fully_refresh_incremental_tables_enabled
    }
    
    response = requests.post(endpoint, json=body, headers=headers)
    response.raise_for_status()
    
    workflow_invocation = response.json()
    workflow_invocation_name = workflow_invocation.get("name")
    logger.info(f"Created workflow invocation: {workflow_invocation_name}")
    return workflow_invocation_name

@task
def is_workflow_invocation_done(workflow_invocation_name, project_id='whejna-modelling-sandbox',
                                region='europe-west3', repository_id='training-repo',
                                expected_statuses=['SUCCEEDED', 'FAILED'],
                                poll_interval=10, timeout=3600):
    """
    Monitor Dataform workflow invocation completion status.
    
    Args:
        workflow_invocation_name: Workflow invocation resource name
        project_id: GCP project ID
        region: GCP region
        repository_id: Dataform repository ID
        expected_statuses: List of statuses that indicate completion
        poll_interval: Seconds between status checks
        timeout: Maximum seconds to wait for completion
    
    Returns:
        str: Final workflow status
    """
    logger.info(f"Monitoring workflow invocation: {workflow_invocation_name}")
    
    base_url = f"https://dataform.googleapis.com/v1beta1/projects/{project_id}/locations/{region}/repositories/{repository_id}"
    endpoint = f"{base_url}/workflowInvocations/{workflow_invocation_name}"
    
    token = get_access_token()
    headers = {
        "Authorization": f"Bearer {token}"
    }
    
    start_time = time.time()
    
    while True:
        response = requests.get(endpoint, headers=headers)
        response.raise_for_status()
        
        workflow_status = response.json()
        current_state = workflow_status.get("state")
        
        logger.debug(f"Current workflow state: {current_state}")
        
        if current_state in expected_statuses:
            logger.info(f"Workflow completed with status: {current_state}")
            return current_state
        
        elapsed = time.time() - start_time
        if elapsed > timeout:
            raise TimeoutError(f"Workflow invocation {workflow_invocation_name} did not complete within {timeout} seconds")
        
        time.sleep(poll_interval)

@flow
def data_transformation_pipeline(description_param, logical_date,
                                 git_commitish='full-version',
                                 project_id='whejna-modelling-sandbox',
                                 region='europe-west3',
                                 repository_id='training-repo',
                                 asynchronous=True,
                                 fully_refresh_incremental_tables_enabled=True,
                                 expected_statuses=['SUCCEEDED', 'FAILED']):
    """
    Data transformation pipeline using Google Cloud Dataform.
    
    Args:
        description_param: Parameter description for compilation
        logical_date: Logical date for processing
        git_commitish: Git commit/branch to use
        project_id: GCP project ID
        region: GCP region
        repository_id: Dataform repository ID
        asynchronous: Whether to run workflow asynchronously
        fully_refresh_incremental_tables_enabled: Whether to fully refresh incremental tables
        expected_statuses: Workflow statuses that indicate completion
    
    Returns:
        str: Final workflow status
    """
    logger = get_run_logger()
    logger.info("Starting data transformation pipeline")
    
    # Step 1: Parse input parameters
    compilation_config = parse_input_params(description_param, logical_date, git_commitish)
    
    # Step 2: Create compilation result
    compilation_result_name = create_compilation_result(
        compilation_config, project_id, region, repository_id
    )
    
    # Step 3: Create workflow invocation
    workflow_invocation_name = create_workflow_invocation(
        compilation_result_name, project_id, region, repository_id,
        asynchronous, fully_refresh_incremental_tables_enabled
    )
    
    # Step 4: Monitor workflow completion
    final_status = is_workflow_invocation_done(
        workflow_invocation_name, project_id, region, repository_id,
        expected_statuses
    )
    
    logger.info(f"Pipeline completed with status: {final_status}")
    return final_status

if __name__ == '__main__':
    # Example execution (would typically be triggered by Prefect deployment)
    data_transformation_pipeline(
        description_param="example_description",
        logical_date="2024-01-15"
    )