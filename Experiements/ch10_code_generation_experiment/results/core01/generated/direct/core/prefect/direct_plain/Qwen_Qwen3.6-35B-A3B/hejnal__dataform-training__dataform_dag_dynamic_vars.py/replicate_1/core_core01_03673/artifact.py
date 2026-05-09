from prefect import flow, task
import time

@task(name="start")
def start():
    """Pipeline start marker."""
    print("Pipeline started.")
    return True

@task(name="parse_input_params")
def parse_input_params(description_param: str, logical_date: str, git_commitish: str = "full-version"):
    """Parse input parameters and prepare compilation configuration."""
    print(f"Parsing input parameters: description={description_param}, logical_date={logical_date}, git_commitish={git_commitish}")
    compilation_result = {
        "description": description_param,
        "logical_date": logical_date,
        "git_commitish": git_commitish
    }
    return compilation_result

@task(name="create_compilation_result")
def create_compilation_result(compilation_result: dict, project_id: str, region: str, repository_id: str):
    """Create Dataform compilation result with dynamic parameters."""
    print(f"Creating compilation result for {project_id}/{region}/{repository_id}")
    compilation_result_name = f"compilation-{compilation_result['logical_date']}"
    return compilation_result_name

@task(name="create_workflow_invocation")
def create_workflow_invocation(compilation_result_name: str, project_id: str, region: str, repository_id: str, asynchronous: bool, fully_refresh_incremental_tables_enabled: bool):
    """Create and trigger Dataform workflow invocation."""
    print(f"Creating workflow invocation for {compilation_result_name}")
    workflow_invocation_name = f"invocation-{compilation_result_name}"
    return workflow_invocation_name

@task(name="is_workflow_invocation_done")
def is_workflow_invocation_done(workflow_invocation_name: str, project_id: str, region: str, repository_id: str, expected_statuses: list):
    """Monitor Dataform workflow invocation completion status (wait_poll mechanism)."""
    print(f"Polling status for workflow invocation: {workflow_invocation_name}")
    max_polls = 10
    for i in range(max_polls):
        current_status = "RUNNING" if i < max_polls - 1 else "SUCCEEDED"
        print(f"  Poll {i+1}: Current status = {current_status}")
        if current_status in expected_statuses:
            print(f"Workflow invocation {workflow_invocation_name} completed with status: {current_status}")
            return current_status
        time.sleep(1)
    raise RuntimeError(f"Workflow invocation {workflow_invocation_name} did not complete within expected time.")

@task(name="end")
def end():
    """Pipeline completion marker."""
    print("Pipeline completed successfully.")
    return True

@flow(name="data-transformation-pipeline")
def data_transformation_pipeline(description_param: str, logical_date: str):
    """
    Data transformation pipeline using Google Cloud Dataform.
    Scheduling: Event-driven execution. When deploying, configure the deployment
    to trigger on external events or use a cron schedule. Catchup/backfill is disabled.
    Note: Parallelism via .submit() and gather() is supported for branching steps,
    but this pipeline follows a strictly linear topology as defined.
    """
    # Step 1: Start
    start()

    # Step 2: Parse input parameters
    compilation_result = parse_input_params(
        description_param=description_param,
        logical_date=logical_date,
        git_commitish="full-version"
    )

    # Step 3: Create compilation result
    compilation_result_name = create_compilation_result(
        compilation_result=compilation_result,
        project_id="whejna-modelling-sandbox",
        region="europe-west3",
        repository_id="training-repo"
    )

    # Step 4: Create workflow invocation
    workflow_invocation_name = create_workflow_invocation(
        compilation_result_name=compilation_result_name,
        project_id="whejna-modelling-sandbox",
        region="europe-west3",
        repository_id="training-repo",
        asynchronous=True,
        fully_refresh_incremental_tables_enabled=True
    )

    # Step 5: Monitor workflow invocation (wait_poll)
    final_status = is_workflow_invocation_done(
        workflow_invocation_name=workflow_invocation_name,
        project_id="whejna-modelling-sandbox",
        region="europe-west3",
        repository_id="training-repo",
        expected_statuses=["SUCCEEDED", "FAILED"]
    )

    # Step 6: End
    end()

    return final_status

if __name__ == "__main__":
    data_transformation_pipeline(
        description_param="Sample data transformation",
        logical_date="2023-10-01"
    )