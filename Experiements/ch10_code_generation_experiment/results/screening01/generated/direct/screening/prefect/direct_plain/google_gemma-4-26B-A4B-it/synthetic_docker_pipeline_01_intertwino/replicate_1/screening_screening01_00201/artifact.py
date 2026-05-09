import subprocess
import logging
from prefect import flow, task

# Configure logging
logger = logging.getLogger(__name__)

@task(retries=1)
def run_load_and_modify(api_url: str, input_pattern: str, output_pattern: str, dataset_id: int, date_column: str, table_name_template: str):
    """
    Mechanism: container_run
    Objective: Load CSV files and reshape them into the intermediate table-data representation.
    """
    # Since exact image names are unknown, we use a placeholder image 'load-and-modify-image'
    # In a real scenario, this would be the specific Docker image.
    command = [
        "docker", "run", "--rm",
        "-v", "/app/data:/app/data",
        "load-and-modify-image",
        "python", "main.py",
        "--api_url", api_url,
        "--input_pattern", input_pattern,
        "--output_pattern", output_pattern.format("placeholder"),
        "--dataset_id", str(dataset_id),
        "--date_column", date_column,
        "--table_name", table_name_template.format("placeholder")
    ]
    logger.info(f"Executing load_and_modify: {command}")
    # Using subprocess to simulate container_run mechanism
    result = subprocess.run(command, capture_output=True, text=True)
    if result.returncode != 0:
        raise RuntimeError(f"load_and_modify failed: {result.stderr}")
    return "table_data_*.json"

@task(retries=1)
def run_reconciliation(api_url: str, reconciliator_id: int, column_name: str, input_pattern: str, output_pattern: str):
    """
    Mechanism: container_run
    Objective: Reconcile values through the reconciliation service.
    """
    command = [
        "docker", "run", "--rm",
        "-v", "/app/data:/app/data",
        "reconciliation-image",
        "python", "main.py",
        "--api_url", api_url,
        "--reconciliator_id", str(reconciliator_id),
        "--column_name", column_name,
        "--input_pattern", input_pattern,
        "--output_pattern", output_pattern.format("placeholder")
    ]
    logger.info(f"Executing reconciliation: {command}")
    result = subprocess.run(command, capture_output=True, text=True)
    if result.returncode != 0:
        raise RuntimeError(f"reconciliation failed: {result.stderr}")
    return "reconciliated_data_*.json"

@task(retries=1)
def run_openmeteo_extension(api_url: str, extender_id: int, properties: str, input_pattern: str, output_pattern: str):
    """
    Mechanism: container_run
    Objective: Enrich reconciled data with weather properties.
    """
    command = [
        "docker", "run", "--rm",
        "-v", "/app/data:/app/data",
        "openmeteo-extension-image",
        "python", "main.py",
        "--api_url", api_url,
        "--extender_id", str(extender_id),
        "--properties", properties,
        "--input_pattern", input_pattern,
        "--output_pattern", output_pattern.format("placeholder")
    ]
    logger.info(f"Executing openmeteo_extension: {command}")
    result = subprocess.run(command, capture_output=True, text=True)
    if result.returncode != 0:
        raise RuntimeError(f"openmeteo_extension failed: {result.stderr}")
    return "openmeteo_extended_data_*.json"

@task(retries=1)
def run_column_extension(api_url: str, id_extender: int, properties: str, input_pattern: str, output_pattern: str):
    """
    Mechanism: container_run
    Objective: Extend the weather-enriched records with additional columns.
    """
    command = [
        "docker", "run", "--rm",
        "-v", "/app/data:/app/data",
        "column-extension-image",
        "python", "main.py",
        "--api_url", api_url,
        "--id_extender", str(id_extender),
        "--properties", properties,
        "--input_pattern", input_pattern,
        "--output_pattern", output_pattern.format("placeholder")
    ]
    logger.info(f"Executing column_extension: {command}")
    result = subprocess.run(command, capture_output=True, text=True)
    if result.returncode != 0:
        raise RuntimeError(f"column_extension failed: {result.stderr}")
    return "column_extended_data_*.json"

@task(retries=1)
def run_save(input_pattern: str, output_filename: str, data_directory: str):
    """
    Mechanism: container_run
    Objective: Persist the processed result as a final CSV output.
    """
    command = [
        "docker", "run", "--rm",
        "-v", f"{data_directory}:/app/data",
        "save-image",
        "python", "main.py",
        "--input_pattern", input_pattern,
        "--output_filename", output_filename,
        "--data_directory", data_directory
    ]
    logger.info(f"Executing save: {command}")
    result = subprocess.run(command, capture_output=True, text=True)
    if result.returncode != 0:
        raise RuntimeError(f"save failed: {result.stderr}")
    return output_filename

@flow(name="pipeline_execution_dag")
def pipeline_execution_dag():
    """
    Containerized Semantic Enrichment Pipeline
    Purpose: Execute a linear containerized enrichment workflow.
    """
    # Configuration / Parameters
    DATA_DIR = "/app/data"
    
    # 1. Load and Modify
    load_output_pattern = "table_data_{}.json"
    table_name_template = "JOT_{}"
    
    step1_files = run_load_and_modify(
        api_url="http://load-and-modify:3003/api/",
        input_pattern="*.csv",
        output_pattern=load_output_pattern,
        dataset_id=2,
        date_column="Fecha_id",
        table_name_template=table_name_template
    )

    # 2. Reconciliation
    reconcile_output_pattern = "reconciliated_data_{}.json"
    step2_files = run_reconciliation(
        api_url="http://reconciliation:3000/api/reconciliation",
        reconciliator_id=1,
        column_name="column_to_reconcile",
        input_pattern=step1_files,
        output_pattern=reconcile_output_pattern
    )

    # 3. OpenMeteo Extension
    openmeteo_output_pattern = "openmeteo_extended_data_{}.json"
    step3_files = run_openmeteo_extension(
        api_url="http://openmeteo:3000/api/extension",
        extender_id=1,
        properties="temperature,humidity",
        input_pattern=step2_files,
        output_pattern=openmeteo_output_pattern
    )

    # 4. Column Extension
    column_ext_output_pattern = "column_extended_data_{}.json"
    step4_files = run_column_extension(
        api_url="http://column-extension:3000/api/extension",
        id_extender=1,
        properties="property1,property2",
        input_pattern=step3_files,
        output_pattern=column_ext_output_pattern
    )

    # 5. Save
    final_file = run_save(
        input_pattern=step4_files,
        output_filename="final_output.csv",
        data_directory=DATA_DIR
    )

    logger.info(f"Pipeline completed successfully. Final file: {final_file}")

if __name__ == "__main__":
    # Note: This flow is intended for manual execution. 
    # For automated execution, a Prefect deployment should be created with a schedule.
    pipeline_execution_dag()