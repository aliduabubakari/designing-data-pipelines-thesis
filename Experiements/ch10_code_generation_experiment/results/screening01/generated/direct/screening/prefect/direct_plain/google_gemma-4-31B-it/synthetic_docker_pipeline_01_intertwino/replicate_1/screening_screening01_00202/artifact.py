import subprocess
from prefect import flow, task

@task(retries=1)
def run_container_step(image_name: str, params: dict):
    """
    Generic helper to execute a container run mechanism.
    Constructs a docker run command with parameters passed as environment variables.
    """
    # Convert params dict to -e KEY=VALUE flags
    env_vars = " ".join([f"-e {k}={v}" for k, v in params.items()])
    
    # Assuming the container needs access to the shared data directory and docker socket
    command = (
        f"docker run --rm "
        f"-v /app/data:/app/data "
        f"-v /var/run/docker.sock:/var/run/docker.sock "
        f"{env_vars} {image_name}"
    )
    
    print(f"Executing: {command}")
    result = subprocess.run(command, shell=True, capture_output=True, text=True)
    
    if result.returncode != 0:
        raise RuntimeError(f"Container {image_name} failed: {result.stderr}")
    
    return result.stdout

@task(retries=1)
def load_and_modify():
    params = {
        "api_url": "http://load-and-modify:3003/api/",
        "input_pattern": "*.csv",
        "output_pattern": "table_data_{}.json",
        "dataset_id": "2",
        "date_column": "Fecha_id",
        "table_name": "JOT_{}"
    }
    # Image name is unknown, using a descriptive placeholder
    return run_container_step("semantic-enrichment/load-and-modify:latest", params)

@task(retries=1)
def reconciliation(previous_step_result):
    params = {
        "api_url": "http://reconciliation:3000/api/reconciliation",
        "reconciliator_id": "1",
        "column_name": "column_to_reconcile",
        "input_pattern": "table_data_*.json",
        "output_pattern": "reconciliated_data_{}.json"
    }
    return run_container_step("semantic-enrichment/reconciliation:latest", params)

@task(retries=1)
def openmeteo_extension(previous_step_result):
    params = {
        "api_url": "http://openmeteo:3000/api/extension",
        "extender_id": "1",
        "properties": "temperature,humidity",
        "input_pattern": "reconciliated_data_*.json",
        "output_pattern": "openmeteo_extended_data_{}.json"
    }
    return run_container_step("semantic-enrichment/openmeteo-extension:latest", params)

@task(retries=1)
def column_extension(previous_step_result):
    params = {
        "api_url": "http://column-extension:3000/api/extension",
        "id_extender": "1",
        "properties": "property1,property2",
        "input_pattern": "openmeteo_extended_data_*.json",
        "output_pattern": "column_extended_data_{}.json"
    }
    return run_container_step("semantic-enrichment/column-extension:latest", params)

@task(retries=1)
def save(previous_step_result):
    params = {
        "input_pattern": "column_extended_data_*.json",
        "output_filename": "final_output.csv",
        "data_directory": "/app/data"
    }
    return run_container_step("semantic-enrichment/save:latest", params)

@flow(name="pipeline_execution_dag")
def synthetic_docker_pipeline_01_intertwino():
    """
    Linear containerized enrichment workflow for semantic enrichment.
    Schedule: Manual (Deployment scheduling can be configured via Prefect UI or CLI).
    """
    # Linear dependency chain
    res1 = load_and_modify()
    res2 = reconciliation(res1)
    res3 = openmeteo_extension(res2)
    res4 = column_extension(res3)
    res5 = save(res4)
    
    return res5

if __name__ == "__main__":
    synthetic_docker_pipeline_01_intertwino()