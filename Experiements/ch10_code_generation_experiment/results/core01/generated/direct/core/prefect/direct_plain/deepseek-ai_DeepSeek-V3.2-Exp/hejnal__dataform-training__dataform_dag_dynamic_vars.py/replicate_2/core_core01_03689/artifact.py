from prefect import flow, task
from prefect.tasks import task_input_hash
from typing import Any, Dict, Optional
import asyncio
from datetime import datetime
import time
import subprocess
import requests
import json
from google.cloud import dataform_v1beta1
from google.api_core.exceptions import GoogleAPIError


@task(cache_key_fn=task_input_hash, retries=0)
def parse_input_params(description_param: str, logical_date: str) -> Dict[str, Any]:
    """
    Parse input parameters and prepare compilation configuration.
    """
    # Parse logical_date if needed
    try:
        parsed_date = datetime.fromisoformat(logical_date.replace('Z', '+00:00'))
    except ValueError:
        parsed_date = datetime.now()
    
    # Prepare compilation configuration with dynamic parameters
    compilation_config = {
        "git_commitish": "full-version",
        "params": {
            "description_param": description_param,
            "logical_date": logical_date,
            "execution_date": parsed_date.isoformat()
        },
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
    compilation_config: Dict[str, Any],
    project_id: str = "whejna-modelling-sandbox",
    region: str = "europe-west3",
    repository_id: str = "training-repo"
) -> str:
    """
    Create Dataform compilation result with dynamic parameters.
    """
    try:
        # Initialize Dataform client
        client = dataform_v1beta1.DataformClient()
        
        # Construct repository path
        repository_path = f"projects/{project_id}/locations/{region}/repositories/{repository_id}"
        
        # Create compilation request
        compilation_request = dataform_v1beta1.CreateCompilationResultRequest(
            parent=repository_path,
            compilation_result=dataform_v1beta1.CompilationResult(
                code_compilation_config=dataform_v1beta1.CompilationResult.CodeCompilationConfig(
                    default_database=compilation_config["code_compilation_config"]["default_database"],
                    default_schema=compilation_config["code_compilation_config"]["default_schema"],
                    assertion_schema=compilation_config["code_compilation_config"]["assertion_schema"],
                    vars=compilation_config["code_compilation_config"]["vars"]
                ),
                git_commitish=compilation_config["git_commitish"]
            )
        )
        
        # Create compilation result
        response = client.create_compilation_result(request=compilation_request)
        
        # Return compilation result name
        return response.name
        
    except GoogleAPIError as e:
        raise Exception(f"Failed to create compilation result: {e}")
    except Exception as e:
        raise Exception(f"Unexpected error creating compilation result: {e}")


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
    """
    try:
        # Initialize Dataform client
        client = dataform_v1beta1.DataformClient()
        
        # Construct repository path
        repository_path = f"projects/{project_id}/locations/{region}/repositories/{repository_id}"
        
        # Create workflow invocation request
        workflow_invocation_request = dataform_v1beta1.CreateWorkflowInvocationRequest(
            parent=repository_path,
            workflow_invocation=dataform_v1beta1.WorkflowInvocation(
                compilation_result=compilation_result_name,
                invocation_config=dataform_v1beta1.InvocationConfig(
                    fully_refresh_incremental_tables_enabled=fully_refresh_incremental_tables_enabled
                )
            )
        )
        
        # Create workflow invocation
        response = client.create_workflow_invocation(request=workflow_invocation_request)
        
        # Return workflow invocation name
        return response.name
        
    except GoogleAPIError as e:
        raise Exception(f"Failed to create workflow invocation: {e}")
    except Exception as e:
        raise Exception(f"Unexpected error creating workflow invocation: {e}")


@task(retries=0)
def is_workflow_invocation_done(
    workflow_invocation_name: str,
    project_id: str = "whejna-modelling-sandbox",
    region: str = "europe-west3",
    repository_id: str = "training-repo",
    expected_statuses: str = "SUCCEEDED, FAILED",
    poll_interval: int = 30,
    max_polls: int = 120
) -> bool:
    """
    Monitor Dataform workflow invocation completion status using polling.
    """
    try:
        # Initialize Dataform client
        client = dataform_v1beta1.DataformClient()
        
        # Parse expected statuses
        expected_status_list = [s.strip() for s in expected_statuses.split(",")]
        
        # Poll for completion
        for poll_count in range(max_polls):
            # Get workflow invocation status
            workflow_invocation = client.get_workflow_invocation(name=workflow_invocation_name)
            
            # Check if invocation is in terminal state
            if workflow_invocation.state.name in expected_status_list:
                if workflow_invocation.state.name == "SUCCEEDED":
                    return True
                else:
                    raise Exception(f"Workflow invocation failed with state: {workflow_invocation.state.name}")
            
            # Wait before next poll
            if poll_count < max_polls - 1:
                time.sleep(poll_interval)
        
        # If we reach here, polling timed out
        raise Exception(f"Workflow invocation polling timed out after {max_polls * poll_interval} seconds")
        
    except GoogleAPIError as e:
        raise Exception(f"Failed to monitor workflow invocation: {e}")
    except Exception as e:
        raise Exception(f"Unexpected error monitoring workflow invocation: {e}")


@flow(name="data-transformation-pipeline")
def data_transformation_pipeline(
    description_param: str = "default_description",
    logical_date: str = None
):
    """
    Data transformation pipeline using Google Cloud Dataform for data processing
    with parameter parsing, compilation, workflow invocation, and state monitoring.
    """
    # Set default logical_date if not provided
    if logical_date is None:
        logical_date = datetime.now().isoformat()
    
    # Pipeline start marker
    print("Starting data-transformation-pipeline")
    
    # Parse input parameters
    compilation_config = parse_input_params(description_param, logical_date)
    
    # Create compilation result
    compilation_result_name = create_compilation_result(
        compilation_config,
        project_id="whejna-modelling-sandbox",
        region="europe-west3",
        repository_id="training-repo"
    )
    
    # Create workflow invocation
    workflow_invocation_name = create_workflow_invocation(
        compilation_result_name,
        project_id="whejna-modelling-sandbox",
        region="europe-west3",
        repository_id="training-repo",
        asynchronous=True,
        fully_refresh_incremental_tables_enabled=True
    )
    
    # Monitor workflow invocation completion
    is_done = is_workflow_invocation_done(
        workflow_invocation_name,
        project_id="whejna-modelling-sandbox",
        region="europe-west3",
        repository_id="training-repo",
        expected_statuses="SUCCEEDED, FAILED"
    )
    
    # Pipeline completion marker
    if is_done:
        print("data-transformation-pipeline completed successfully")
    else:
        print("data-transformation-pipeline did not complete successfully")


if __name__ == "__main__":
    # Event-driven execution - no fixed schedule
    # For production deployment, consider using Prefect deployments with event triggers
    data_transformation_pipeline()