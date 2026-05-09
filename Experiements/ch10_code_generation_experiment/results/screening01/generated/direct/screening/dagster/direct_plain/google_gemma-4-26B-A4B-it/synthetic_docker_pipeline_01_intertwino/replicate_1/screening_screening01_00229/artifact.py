import subprocess
import logging
from dagster import op, job, Config, Out, Output, RetryPolicy

class ContainerConfig(Config):
    docker_socket: str = "unix://var/run/docker.sock"
    data_directory: str = "/app/data"

class LoadAndModifyConfig(Config):
    api_url: str = "http://load-and-modify:3003/api/"
    input_pattern: str = "*.csv"
    output_pattern: str = "table_data_{}.json"
    dataset_id: int = 2
    date_column: str = "Fecha_id"
    table_name: str = "JOT_{}"

class ReconciliationConfig(Config):
    api_url: str = "http://reconciliation:3000/api/reconciliation"
    reconciliator_id: int = 1
    column_name: str = "column_to_reconcile"
    input_pattern: str = "table_data_*.json"
    output_pattern: str = "reconciliated_data_{}.json"

class OpenMeteoConfig(Config):
    api_url: str = "http://openmeteo:3000/api/extension"
    extender_id: int = 1
    properties: str = "temperature,humidity"
    input_pattern: str = "reconciliated_data_*.json"
    output_pattern: str = "openmeteo_extended_data_{}.json"

class ColumnExtensionConfig(Config):
    api_url: str = "http://column-extension:3000/api/extension"
    id_extender: int = 1
    properties: str = "property1,property2"
    input_pattern: str = "openmeteo_extended_data_*.json"
    output_pattern: str = "column_extended_data_{}.json"

class SaveConfig(Config):
    input_pattern: str = "column_extended_data_*.json"
    output_filename: str = "final_output.csv"
    data_directory: str = "/app/data"

def run_container_command(command: list[str]):
    """Helper to simulate container execution via subprocess."""
    logging.info(f"Executing container command: {' '.join(command)}")
    # In a real environment, this would call docker run or a similar orchestrator
    # result = subprocess.run(command, check=True, capture_output=True, text=True)
    # return result.stdout
    return "Container execution successful"

@op(retry_policy=RetryPolicy(max_retries=1))
def load_and_modify(config: LoadAndModifyConfig, container: ContainerConfig) -> str:
    """Load CSV files and reshape them into intermediate table-data representation."""
    cmd = [
        "docker", "run", "--socket", container.docker_socket,
        "--volume", f"{container.data_directory}:/app/data",
        "load-and-modify-image",
        "--api-url", config.api_url,
        "--input", config.input_pattern,
        "--output-pattern", config.output_pattern,
        "--dataset-id", str(config.dataset_id),
        "--date-col", config.date_column,
        "--table-name", config.table_name.format("batch_01")
    ]
    run_container_command(cmd)
    return "table_data_batch_01.json"

@op(retry_policy=RetryPolicy(max_retries=1))
def reconciliation(
    input_file: str, 
    config: ReconciliationConfig, 
    container: ContainerConfig
) -> str:
    """Reconcile values through the reconciliation service."""
    cmd = [
        "docker", "run", "--socket", container.docker_socket,
        "--volume", f"{container.data_directory}:/app/data",
        "reconciliation-image",
        "--api-url", config.api_url,
        "--reconciliator-id", str(config.reconciliator_id),
        "--column", config.column_name,
        "--input", input_file,
        "--output-pattern", config.output_pattern.format("batch_01")
    ]
    run_container_command(cmd)
    return "reconciliated_data_batch_01.json"

@op(retry_policy=RetryPolicy(max_retries=1))
def openmeteo_extension(
    input_file: str, 
    config: OpenMeteoConfig, 
    container: ContainerConfig
) -> str:
    """Enrich reconciled data with weather properties."""
    cmd = [
        "docker", "run", "--socket", container.docker_socket,
        "--volume", f"{container.data_directory}:/app/data",
        "openmeteo-extension-image",
        "--api-url", config.api_url,
        "--extender-id", str(config.extender_id),
        "--properties", config.properties,
        "--input", input_file,
        "--output-pattern", config.output_pattern.format("batch_01")
    ]
    run_container_command(cmd)
    return "openmeteo_extended_data_batch_01.json"

@op(retry_policy=RetryPolicy(max_retries=1))
def column_extension(
    input_file: str, 
    config: ColumnExtensionConfig, 
    container: ContainerConfig
) -> str:
    """Extend the weather-enriched records with additional columns."""
    cmd = [
        "docker", "run", "--socket", container.docker_socket,
        "--volume", f"{container.data_directory}:/app/data",
        "column-extension-image",
        "--api-url", config.api_url,
        "--id-extender", str(config.id_extender),
        "--properties", config.properties,
        "--input", input_file,
        "--output-pattern", config.output_pattern.format("batch_01")
    ]
    run_container_command(cmd)
    return "column_extended_data_batch_01.json"

@op(retry_policy=RetryPolicy(max_retries=1))
def save(
    input_file: str, 
    config: SaveConfig, 
    container: ContainerConfig
) -> str:
    """Persist the processed result as a final CSV output."""
    cmd = [
        "docker", "run", "--socket", container.docker_socket,
        "--volume", f"{container.data_directory}:/app/data",
        "save-image",
        "--input-pattern", config.input_pattern,
        "--output-filename", config.output_filename,
        "--data-dir", config.data_directory
    ]
    run_container_command(cmd)
    return config.output_filename

@job(name="pipeline_execution_dag")
def pipeline_execution_dag(
    container_env: ContainerConfig,
    load_cfg: LoadAndModifyConfig,
    recon_cfg: ReconciliationConfig,
    weather_cfg: OpenMeteoConfig,
    col_cfg: ColumnExtensionConfig,
    save_cfg: SaveConfig
):
    """Containerized Semantic Enrichment Pipeline."""
    
    # Step 1: Load and Modify
    table_data = load_and_modify(load_cfg, container_env)
    
    # Step 2: Reconciliation
    reconciled_data = reconciliation(table_data, recon_cfg, container_env)
    
    # Step 3: OpenMeteo Extension
    weather_data = openmeteo_extension(reconciled_data, weather_cfg, container_env)
    
    # Step 4: Column Extension
    column_data = column_extension(weather_data, col_cfg, container_env)
    
    # Step 5: Save
    save(column_data, save_cfg, container_env)

if __name__ == "__main__":
    # Local execution with default configs
    pipeline_execution_dag.execute_in_process(
        container_env=ContainerConfig(),
        load_cfg=LoadAndModifyConfig(),
        recon_cfg=ReconciliationConfig(),
        weather_cfg=OpenMeteoConfig(),
        col_cfg=ColumnExtensionConfig(),
        save_cfg=SaveConfig()
    )