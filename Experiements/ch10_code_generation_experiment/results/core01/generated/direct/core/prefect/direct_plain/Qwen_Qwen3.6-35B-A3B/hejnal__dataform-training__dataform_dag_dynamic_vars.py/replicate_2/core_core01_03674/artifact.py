import time
from prefect import flow, task

@task(name="start_marker")
def start_marker():
    """Pipeline start marker."""
    print("Pipeline started.")
    return True

@task(name="parse_input_params")
def parse_input_params(description_param: str, logical_date: str, git_commitish: str = "full-version"):
    """Parse input parameters and prepare compilation configuration."""
    print(f"Parsing params: description={description_param}, logical_date={logical_date}, git_commitish={git_commitish}")
    compilation_result = {
        "description": description_param,
        "logical_date": logical_date,
        "git_commitish": git_commitish,
        "config": "compiled_config_v1"
    }
    return compilation_result

@task(name="create_compilation_result")
def create_compilation_result(compilation_result: dict, project_id: str = "whejna-modelling-sandbox", region: str = "europe-west3", repository_id: str = "training-repo"):
    """Create Dataform compilation result with dynamic parameters."""
    print(f"Creating compilation result for {project_id}/{region}/{repository_id}")
    compilation_result_name = f"projects/{project_id}/locations/{region}/repositories/{repository_id}/compilationResults/{int(time.time())}"
    print(f"Compilation result created: {compilation_result_name}")
    return compilation_result_name

@task(name="create_workflow_invocation")
def create_workflow_invocation(compilation_result_name: str, project_id: str = "whejna-modelling-sandbox", region: str = "europe-west3", repository_id: str = "training-repo", asynchronous: bool = True, fully_refresh_incremental_tables_enabled: bool = True):
    """Create and trigger Dataform workflow invocation."""
    print(f"Creating workflow invocation for {compilation_result_name}")
    workflow_invocation_name = f"projects/{project_id}/locations/{region}/repositories/{repository_id}/workflowInvocations/{int(time.time())}"
    print(f"Workflow invocation created: {workflow_invocation_name}")
    return workflow_invocation_name

@task(name="is_workflow_invocation_done")
def is_workflow_invocation_done(workflow_invocation_name: str, project_id: str = "whejna-modelling-sandbox", region: str = "europe-west3", repository_id: str = "training-repo", expected_statuses: list = None):
    """Monitor Dataform workflow invocation completion status."""
    if expected_statuses is None:
        expected_statuses = ["SUCCEEDED", "FAILED"]

    print(f"Polling status for {workflow_invocation_name}")
    max_retries = 60
    poll_interval = 5
    for i in range(max_retries):
        # Simulate status check (replace with actual Dataform API call in production)
        simulated_status = "SUCCEEDED" if i > 2 else "RUNNING"
        print(f"Poll attempt {i+1}: status={simulated_status}")

        if simulated_status in expected_statuses:
            print(f"Workflow invocation completed with status: {simulated_status}")
            return simulated_status

        time.sleep(poll_interval)

    raise RuntimeError(f"Workflow invocation {workflow_invocation_name} did not complete within {max_retries * poll_interval} seconds.")

@task(name="end_marker")
def end_marker():
    """Pipeline completion marker."""
    print("Pipeline completed successfully.")
    return True

@flow(name="data-transformation-pipeline")
def flow(description_param: str = "default_description", logical_date: str = "2023-01-01"):
    """
    Data transformation pipeline using Google Cloud Dataform for data processing
    with parameter parsing, compilation, workflow invocation, and state monitoring.
    """
    # Scheduling: This flow is designed for event-driven execution.
    # When deploying, configure a schedule or event trigger (e.g., Cloud Run Eventarc, Pub/Sub)
    # with catchup/backfill set to False.

    start = start_marker()
    compilation_result = parse_input_params(description_param=description_param, logical_date=logical_date)
    compilation_result_name = create_compilation_result(compilation_result=compilation_result)
    workflow_invocation_name = create_workflow_invocation(compilation_result_name=compilation_result_name)
    final_status = is_workflow_invocation_done(workflow_invocation_name=workflow_invocation_name)
    end = end_marker()

    return {
        "start": start,
        "compilation_result_name": compilation_result_name,
        "workflow_invocation_name": workflow_invocation_name,
        "final_status": final_status,
        "end": end
    }

if __name__ == '__main__':
    flow()