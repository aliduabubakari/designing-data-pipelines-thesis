import time
from prefect import flow, task

@task(name="start")
def start():
    """Pipeline start marker."""
    print("Pipeline started.")

@task(name="parse_input_params")
def parse_input_params(description_param: str, logical_date: str, git_commitish: str = "full-version"):
    """Parse input parameters and prepare compilation configuration."""
    compilation_result = {
        "description": description_param,
        "logical_date": logical_date,
        "git_commitish": git_commitish
    }
    print(f"Parsed compilation result: {compilation_result}")
    return compilation_result

@task(name="create_compilation_result")
def create_compilation_result(compilation_result: dict, project_id: str, region: str, repository_id: str):
    """Create Dataform compilation result with dynamic parameters."""
    compilation_result_name = f"{project_id}/{region}/{repository_id}/compilation/{compilation_result['logical_date']}"
    print(f"Created compilation result: {compilation_result_name}")
    return compilation_result_name

@task(name="create_workflow_invocation")
def create_workflow_invocation(compilation_result_name: str, project_id: str, region: str, repository_id: str, asynchronous: bool = True, fully_refresh_incremental_tables_enabled: bool = True):
    """Create and trigger Dataform workflow invocation."""
    workflow_invocation_name = f"{project_id}/{region}/{repository_id}/invocations/{compilation_result_name.split('/')[-1]}"
    print(f"Triggered workflow invocation: {workflow_invocation_name}")
    return workflow_invocation_name

@task(name="is_workflow_invocation_done")
def is_workflow_invocation_done(workflow_invocation_name: str, project_id: str, region: str, repository_id: str, expected_statuses: list = None):
    """Monitor Dataform workflow invocation completion status."""
    if expected_statuses is None:
        expected_statuses = ["SUCCEEDED", "FAILED"]

    print(f"Polling status for workflow invocation: {workflow_invocation_name}")
    max_polls = 10
    for i in range(max_polls):
        # In production, replace with actual Dataform API status check
        simulated_status = "RUNNING" if i < 3 else "SUCCEEDED"
        print(f"  Poll {i+1}: Current status is {simulated_status}")

        if simulated_status in expected_statuses:
            print(f"Workflow invocation completed with status: {simulated_status}")
            return simulated_status

        time.sleep(2)

    raise RuntimeError(f"Workflow invocation {workflow_invocation_name} did not complete within expected time.")

@task(name="end")
def end():
    """Pipeline completion marker."""
    print("Pipeline completed successfully.")

@flow(name="data-transformation-pipeline")
def data_transformation_pipeline(description_param: str = "default_description", logical_date: str = "2023-01-01"):
    """
    Data transformation pipeline using Google Cloud Dataform for data processing.
    Scheduling: Event-driven. Configure deployment with event trigger or schedule as needed.
    Catchup/Backfill: False
    """
    start()
    compilation_result = parse_input_params(description_param=description_param, logical_date=logical_date)
    compilation_result_name = create_compilation_result(compilation_result=compilation_result)
    workflow_invocation_name = create_workflow_invocation(compilation_result_name=compilation_result_name)
    is_workflow_invocation_done(workflow_invocation_name=workflow_invocation_name)
    end()

if __name__ == "__main__":
    data_transformation_pipeline()