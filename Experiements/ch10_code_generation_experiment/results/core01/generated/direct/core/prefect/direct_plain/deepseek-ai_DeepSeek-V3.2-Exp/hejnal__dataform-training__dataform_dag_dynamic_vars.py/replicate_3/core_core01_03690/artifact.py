from prefect import flow, task
from prefect.tasks import task_inputs
from typing import Any, Dict, Optional
import asyncio
from datetime import datetime
import time
import subprocess
import requests
import json
from google.cloud import dataform_v1beta1
from google.api_core.exceptions import GoogleAPICallError


@task(retries=0, retry_delay_seconds=0)
def parse_input_params(description_param: str, logical_date: str) -> Dict[str, Any]:
    """
    Parse input parameters and prepare compilation configuration.
    """
    # Prepare compilation configuration with dynamic parameters
    compilation_config = {
        "git_commitish": "full-version",
        "params": {
            "description_param": description_param,
            "logical_date": logical_date
        }
    }
    return compilation_config


@task(retries=0, retry_delay_seconds=0)
def create_compilation_result(
    compilation_result: Dict[str, Any],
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
                git_commitish=compilation_result["git_commitish"],
                code_compilation_config=dataform_v1beta1.CompilationResult.CodeCompilationConfig(
                    vars=compilation_result["params"]
                )
            )
        )
        
        # Create compilation result
        response = client.create_compilation_result(request=compilation_request)
        
        # Return compilation result name
        return response.name
        
    except GoogleAPICallError as e:
        raise Exception(f"Failed to create compilation result: {e}")
    except Exception as e:
        raise Exception(f"Unexpected error creating compilation result: {e}")


@task(retries=0, retry_delay_seconds=0)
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
                invocation_config=dataform_v1beta1.WorkflowInvocation.InvocationConfig(
                    fully_refresh_incremental_tables_enabled=fully_refresh_incremental_tables_enabled
                )
            )
        )
        
        # Create workflow invocation
        response = client.create_workflow_invocation(request=workflow_invocation_request)
        
        # Return workflow invocation name
        return response.name
        
    except GoogleAPICallError as e:
        raise Exception(f"Failed to create workflow invocation: {e}")
    except Exception as e:
        raise Exception(f"Unexpected error creating workflow invocation: {e}")


@task(retries=0, retry_delay_seconds=0)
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
    try:
        # Initialize Dataform client
        client = dataform_v1beta1.DataformClient()
        
        # Parse expected statuses
        expected_status_list = [s.strip() for s in expected_statuses.split(",")]
        
        # Poll for completion
        while True:
            # Get workflow invocation status
            workflow_invocation = client.get_workflow_invocation(
                name=workflow_invocation_name
            )
            
            # Check if workflow invocation is in terminal state
            if workflow_invocation.state.name in expected_status_list:
                if workflow_invocation.state.name == "SUCCEEDED":
                    return True
                else:
                    raise Exception(f"Workflow invocation failed with state: {workflow_invocation.state.name}")
            
            # Wait before polling again
            time.sleep(30)
            
    except GoogleAPICallError as e:
        raise Exception(f"Failed to monitor workflow invocation: {e}")
    except Exception as e:
        raise Exception(f"Unexpected error monitoring workflow invocation: {e}")


@flow(name="data-transformation-pipeline")
def data_transformation_pipeline(
    description_param: str = "default_description",
    logical_date: str = datetime.now().strftime("%Y-%m-%d")
):
    """
    Data transformation pipeline using Google Cloud Dataform for data processing
    with parameter parsing, compilation, workflow invocation, and state monitoring.
    """
    # Pipeline start marker
    print("Starting data transformation pipeline...")
    
    # Parse input parameters
    compilation_config = parse_input_params(description_param, logical_date)
    
    # Create compilation result
    compilation_result_name = create_compilation_result(compilation_config)
    
    # Create workflow invocation
    workflow_invocation_name = create_workflow_invocation(compilation_result_name)
    
    # Monitor workflow invocation completion
    is_done = is_workflow_invocation_done(workflow_invocation_name)
    
    # Pipeline completion marker
    if is_done:
        print("Data transformation pipeline completed successfully.")
    else:
        print("Data transformation pipeline completed with issues.")


if __name__ == "__main__":
    # Event-driven execution - no schedule defined
    # For production deployment, consider using Prefect deployments with event triggers
    data_transformation_pipeline()