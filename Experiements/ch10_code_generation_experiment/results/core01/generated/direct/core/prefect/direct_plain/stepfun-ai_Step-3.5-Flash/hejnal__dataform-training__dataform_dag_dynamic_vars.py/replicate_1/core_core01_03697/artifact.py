import time
import requests
from prefect import flow, task
import google.auth
import google.auth.transport.requests

# Constants for Google Cloud Dataform
PROJECT_ID = "whejna-modelling-sandbox"
REGION = "europe-west3"
REPOSITORY_ID = "training-repo"
GIT_COMMITISH = "full-version"
EXPECTED_STATUSES = ["SUCCEEDED", "FAILED"]
POLL_INTERVAL = 10  # seconds
TIMEOUT = 600  # 10 minutes


def get_access_token():
    """Get Google Cloud access token using Application Default Credentials."""
    credentials, _ = google.auth.default()
    auth_request = google.auth.transport.requests.Request()
    credentials.refresh(auth_request)
    return credentials.token


@task
def start():
    """Pipeline start marker."""
    return "pipeline_started"


@task
def parse_input_params(description_param, logical_date):
    """
    Parse input parameters and prepare compilation configuration.
    
    Inputs:
        description_param: Parameter description
        logical_date: Logical execution date
    Outputs:
        compilation_result: Dictionary with compilation configuration
    """
    compilation_result = {
        "git_commitish": GIT_COMMITISH,
        "description_param": description_param,
        "logical_date": logical_date
    }
    return compilation_result


@task
def create_compilation_result(compilation_result):
    """
    Create Dataform compilation result with dynamic parameters.
    
    Inputs:
        compilation_result: Dictionary from parse_input_params
    Outputs:
        compilation_result_name: Resource name of created compilation
    """
    base_url = f"https://dataform.googleapis.com/v1beta1/projects/{PROJECT_ID}/locations/{REGION}/repositories/{REPOSITORY_ID}"
    url = f"{base_url}/compilations"
    
    body = {
        "gitCommitish": compilation_result["git_commitish"],
        "compilationOverrides": {
            "vars": {
                "description_param": compilation_result["description_param"],
                "logical_date": compilation_result["logical_date"]
            }
        }
    }
    
    token = get_access_token()
    headers = {
        "Authorization": f"Bearer {token}",
        "Content-Type": "application/json"
    }
    
    response = requests.post(url, json=body, headers=headers)
    response.raise_for_status()
    compilation = response.json()
    
    return compilation["name"]


@task
def create_workflow_invocation(compilation_result_name):
    """
    Create and trigger Dataform workflow invocation.
    
    Inputs:
        compilation_result_name: Resource name of compilation
    Outputs:
        workflow_invocation_name: Resource name of workflow invocation
    """
    base_url = f"https://dataform.googleapis.com/v1beta1/projects/{PROJECT_ID}/locations/{REGION}/repositories/{REPOSITORY_ID}"
    url = f"{base_url}/workflowInvocations"
    
    body = {
        "compilationResult": compilation_result_name,
        "async": True,
        "fullyRefreshIncrementalTablesEnabled": True
    }
    
    token = get_access_token()
    headers = {
        "Authorization": f"Bearer {token}",
        "Content-Type": "application/json"
    }
    
    response = requests.post(url, json=body, headers=headers)
    response.raise_for_status()
    invocation = response.json()
    
    return invocation["name"]


@task
def is_workflow_invocation_done(workflow_invocation_name):
    """
    Monitor Dataform workflow invocation completion status.
    
    Inputs:
        workflow_invocation_name: Resource name of workflow invocation
    Outputs:
        final_state: Final state of workflow invocation
    """
    base_url = f"https://dataform.googleapis.com/v1beta1/projects/{PROJECT_ID}/locations/{REGION}/repositories/{REPOSITORY_ID}"
    url = f"{base_url}/workflowInvocations/{workflow_invocation_name}"
    
    token = get_access_token()
    headers = {
        "Authorization": f"Bearer {token}",
        "Content-Type": "application/json"
    }
    
    start_time = time.time()
    while True:
        response = requests.get(url, headers=headers)
        response.raise_for_status()
        invocation = response.json()
        state = invocation.get("state")
        
        if state in EXPECTED_STATUSES:
            if state == "FAILED":
                raise Exception(f"Workflow invocation {workflow_invocation_name} failed.")
            return state
        
        if time.time() - start_time > TIMEOUT:
            raise TimeoutError(f"Workflow invocation {workflow_invocation_name} did not complete within {TIMEOUT} seconds.")
        
        time.sleep(POLL_INTERVAL)


@task
def end():
    """Pipeline completion marker."""
    return "pipeline_completed"


@flow(name="data-transformation-pipeline")
def data_transformation_pipeline(description_param, logical_date):
    """
    Data transformation pipeline using Google Cloud Dataform.
    
    This flow is event-driven and does not require catchup.
    For deployment scheduling, use a Prefect deployment with appropriate triggers.
    """
    start_result = start()
    compilation_config = parse_input_params(description_param, logical_date)
    compilation_name = create_compilation_result(compilation_config)
    workflow_invocation_name = create_workflow_invocation(compilation_name)
    final_state = is_workflow_invocation_done(workflow_invocation_name)
    end_result = end()
    
    return {
        "start": start_result,
        "compilation_config": compilation_config,
        "compilation_name": compilation_name,
        "workflow_invocation_name": workflow_invocation_name,
        "final_state": final_state,
        "end": end_result
    }


if __name__ == '__main__':
    # Example local execution with sample parameters
    data_transformation_pipeline(description_param="test_description", logical_date="2024-01-01")