"""
Data transformation pipeline using Google Cloud Dataform.
Pipeline ID: hejnal__dataform-training__dataform_dag_dynamic_vars.py
"""

from prefect import flow, task
from typing import Dict, Any
from datetime import datetime
import time

# Configuration constants
PROJECT_ID = "whejna-modelling-sandbox"
REGION = "europe-west3"
REPOSITORY_ID = "training-repo"
EXPECTED_STATUSES = ["SUCCEEDED", "FAILED"]
POLL_INTERVAL = 30  # seconds
POLL_TIMEOUT = 3600  # seconds (1 hour)


@task
def start() -> Dict[str, Any]:
    """Pipeline start marker."""
    return {
        "status": "started",
        "timestamp": datetime.utcnow().isoformat()
    }


@task
def parse_input_params(
    description_param: str,
    logical_date: str,
    git_commitish: str = "full-version"
) -> Dict[str, Any]:
    """
    Parse input parameters and prepare compilation configuration.

    Args:
        description_param: Description parameter for the pipeline
        logical_date: Logical execution date
        git_commitish: Git commit reference

    Returns:
        Dictionary containing compilation result configuration
    """
    compilation_result = {
        "description": description_param,
        "logical_date": logical_date,
        "git_commitish": git_commitish,
        "project_id": PROJECT_ID,
        "region": REGION,
        "repository_id": REPOSITORY_ID
    }
    return compilation_result


@task
def create_compilation_result(
    compilation_result: Dict[str, Any]
) -> str:
    """
    Create Dataform compilation result with dynamic parameters.

    Args:
        compilation_result: Compilation configuration dictionary

    Returns:
        Compilation result name/reference
    """
    # In production, use Google Cloud Dataform API:
    # from google.cloud import dataform_v1beta1
    # client = dataform_v1beta1.DataformClient()
    # response = client.create_compilation_result(
    #     parent=f"projects/{PROJECT_ID}/locations/{REGION}/repositories/{REPOSITORY_ID}",
    #     compilation_result={
    #         "git_commitish": compilation_result["git_commitish"],
    #         "workspace": None
    #     }
    # )
    # return response.name

    compilation_result_name = (
        f"projects/{compilation_result['project_id']}/"
        f"locations/{compilation_result['region']}/"
        f"repositories/{compilation_result['repository_id']}/"
        f"compilationResults/compilation-result-{int(time.time())}"
    )

    print(f"Created compilation result: {compilation_result_name}")
    print(f"  Git commitish: {compilation_result['git_commitish']}")
    return compilation_result_name


@task
def create_workflow_invocation(
    compilation_result_name: str,
    fully_refresh_incremental_tables_enabled: bool = True
) -> str:
    """
    Create and trigger Dataform workflow invocation.

    Args:
        compilation_result_name: Reference to the compilation result
        fully_refresh_incremental_tables_enabled: Whether to fully refresh

    Returns:
        Workflow invocation name/reference
    """
    # In production, use Google Cloud Dataform API:
    # from google.cloud import dataform_v1beta1
    # client = dataform_v1beta1.DataformClient()
    # parent = f"projects/{PROJECT_ID}/locations/{REGION}/repositories/{REPOSITORY_ID}"
    # response = client.create_workflow_invocation(
    #     parent=parent,
    #     workflow_invocation={
    #         "compilation_result": compilation_result_name,
    #         "fully_refresh_incremental_tables_enabled": fully_refresh_incremental_tables_enabled
    #     }
    # )
    # return response.name

    workflow_invocation_name = (
        f"{compilation_result_name}/workflowInvocations/"
        f"workflow-invocation-{int(time.time())}"
    )

    print(f"Created workflow invocation: {workflow_invocation_name}")
    print(f"  Asynchronous: True")
    print(f"  Fully refresh incremental tables: {fully_refresh_incremental_tables_enabled}")

    return workflow_invocation_name


@task
def is_workflow_invocation_done(
    workflow_invocation_name: str,
    poll_interval: int = POLL_INTERVAL,
    poll_timeout: int = POLL_TIMEOUT
) -> Dict[str, Any]:
    """
    Monitor Dataform workflow invocation completion status.
    Implements wait_poll mechanism.

    Args:
        workflow_invocation_name: Reference to the workflow invocation
        poll_interval: Interval between status checks in seconds
        poll_timeout: Maximum time to wait in seconds

    Returns:
        Dictionary with final status and workflow invocation details
    """
    start_time = time.time()

    # In production, use Google Cloud Dataform API:
    # from google.cloud import dataform_v1beta1
    # client = dataform_v1beta1.DataformClient()
    # invocation = client.get_workflow_invocation(name=workflow_invocation_name)
    # state = invocation.state

    # Simulated polling for demonstration
    simulated_states = ["QUEUED", "RUNNING", "RUNNING", "RUNNING", "SUCCEEDED"]
    state_index = 0

    while True:
        elapsed_time = time.time() - start_time

        if elapsed_time > poll_timeout:
            raise TimeoutError(
                f"Workflow invocation monitoring timed out after {poll_timeout} seconds"
            )

        # Get current state (simulated for demo)
        current_state = simulated_states[min(state_index, len(simulated_states) - 1)]
        state_index += 1

        print(f"Workflow invocation state: {current_state} "
              f"(elapsed: {elapsed_time:.1f}s)")

        if current_state in EXPECTED_STATUSES:
            break

        time.sleep(poll_interval)

    result = {
        "workflow_invocation_name": workflow_invocation_name,
        "final_state": current_state,
        "elapsed_time": elapsed_time
    }

    if current_state == "FAILED":
        raise RuntimeError(f"Workflow invocation failed: {workflow_invocation_name}")

    return result


@task
def end(workflow_result: Dict[str, Any]) -> Dict[str, Any]:
    """
    Pipeline completion marker.

    Args:
        workflow_result: Result from workflow invocation monitoring

    Returns:
        Final pipeline status
    """
    return {
        "status": "completed",
        "workflow_invocation": workflow_result.get("workflow_invocation_name"),
        "final_state": workflow_result.get("final_state"),
        "elapsed_time": workflow_result.get("elapsed_time"),
        "timestamp": datetime.utcnow().isoformat()
    }


@flow(name="data-transformation-pipeline")
def data_transformation_pipeline(
    description_param: str = "default_description",
    logical_date: str = None,
    git_commitish: str = "full-version"
) -> Dict[str, Any]:
    """
    Data transformation pipeline using Google Cloud Dataform.

    Processes data using Google Cloud Dataform with dynamic parameter
    injection, including parameter parsing, compilation, workflow
    invocation, and state monitoring.

    Args:
        description_param: Description parameter for the pipeline
        logical_date: Logical execution date (defaults to current date)
        git_commitish: Git commit reference

    Returns:
        Dictionary containing final pipeline status and results
    """
    # Set default logical_date if not provided
    if logical_date is None:
        logical_date = datetime.utcnow().strftime("%Y-%m-%d")

    # Step 1: Start
    start_result = start()

    # Step 2: Parse input parameters
    compilation_config = parse_input_params(
        description_param=description_param,
        logical_date=logical_date,
        git_commitish=git_commitish
    )

    # Step 3: Create compilation result
    compilation_result_name = create_compilation_result(
        compilation_result=compilation_config
    )

    # Step 4: Create workflow invocation
    workflow_invocation_name = create_workflow_invocation(
        compilation_result_name=compilation_result_name,
        fully_refresh_incremental_tables_enabled=True
    )

    # Step 5: Monitor workflow invocation (wait_poll)
    workflow_result = is_workflow_invocation_done(
        workflow_invocation_name=workflow_invocation_name
    )

    # Step 6: End
    final_result = end(workflow_result=workflow_result)

    return final_result


# Deployment scheduling note:
# This pipeline is configured for event-driven scheduling.
# To deploy with event-based triggers:
#   prefect deployment build <module>:data_transformation_pipeline --name dataform-deployment
# Configure event triggers via Prefect Cloud/Server UI or API
# to respond to external events (e.g., Cloud Pub/Sub, webhook triggers)

if __name__ == "__main__":
    result = data_transformation_pipeline(
        description_param="sample_data_transformation",
        logical_date="2024-01-15"
    )
    print(f"Pipeline completed: {result}")