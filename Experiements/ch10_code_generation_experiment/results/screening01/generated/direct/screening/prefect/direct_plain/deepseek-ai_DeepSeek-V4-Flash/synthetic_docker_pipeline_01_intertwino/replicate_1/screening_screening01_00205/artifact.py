from prefect import flow, task
from prefect_docker import DockerContainer
from prefect.logging import get_run_logger
import glob
import json
import os
from typing import Optional


@task(retries=1)
def load_and_modify(
    api_url: str = "http://load-and-modify:3003/api/",
    input_pattern: str = "*.csv",
    output_pattern: str = "table_data_{}.json",
    dataset_id: int = 2,
    date_column: str = "Fecha_id",
    table_name: str = "JOT_{}",
    data_directory: str = "/app/data",
) -> list[str]:
    """Load CSV files and reshape them into intermediate table-data representation."""
    logger = get_run_logger()
    logger.info("Starting load_and_modify step")

    # Find input CSV files
    csv_files = glob.glob(os.path.join(data_directory, input_pattern))
    if not csv_files:
        logger.warning(f"No CSV files found matching pattern: {input_pattern}")
        return []

    output_files = []
    for csv_file in csv_files:
        base_name = os.path.splitext(os.path.basename(csv_file))[0]
        output_file = os.path.join(data_directory, output_pattern.format(base_name))

        # Use DockerContainer to run the load-and-modify container
        container = DockerContainer(
            image="load-and-modify:latest",  # Placeholder - replace with actual image
            command=f"python process.py --input {csv_file} --output {output_file} --api-url {api_url} --dataset-id {dataset_id} --date-column {date_column} --table-name {table_name.format(base_name)}",
            volumes={data_directory: {"bind": data_directory, "mode": "rw"}},
            network="host",
        )
        result = container.run()
        logger.info(f"Load and modify completed for {csv_file}: {result}")

        if os.path.exists(output_file):
            output_files.append(output_file)

    return output_files


@task(retries=1)
def reconciliation(
    input_files: list[str],
    api_url: str = "http://reconciliation:3000/api/reconciliation",
    reconciliator_id: int = 1,
    column_name: str = "column_to_reconcile",
    input_pattern: str = "table_data_*.json",
    output_pattern: str = "reconciliated_data_{}.json",
    data_directory: str = "/app/data",
) -> list[str]:
    """Reconcile values through the reconciliation service."""
    logger = get_run_logger()
    logger.info("Starting reconciliation step")

    if not input_files:
        logger.warning("No input files provided for reconciliation")
        return []

    output_files = []
    for input_file in input_files:
        base_name = os.path.splitext(os.path.basename(input_file))[0]
        # Remove prefix to get the original identifier
        identifier = base_name.replace("table_data_", "", 1)
        output_file = os.path.join(data_directory, output_pattern.format(identifier))

        # Use DockerContainer to run the reconciliation container
        container = DockerContainer(
            image="reconciliation:latest",  # Placeholder - replace with actual image
            command=f"python reconcile.py --input {input_file} --output {output_file} --api-url {api_url} --reconciliator-id {reconciliator_id} --column-name {column_name}",
            volumes={data_directory: {"bind": data_directory, "mode": "rw"}},
            network="host",
        )
        result = container.run()
        logger.info(f"Reconciliation completed for {input_file}: {result}")

        if os.path.exists(output_file):
            output_files.append(output_file)

    return output_files


@task(retries=1)
def openmeteo_extension(
    input_files: list[str],
    api_url: str = "http://openmeteo:3000/api/extension",
    extender_id: int = 1,
    properties: str = "temperature,humidity",
    input_pattern: str = "reconciliated_data_*.json",
    output_pattern: str = "openmeteo_extended_data_{}.json",
    data_directory: str = "/app/data",
) -> list[str]:
    """Enrich reconciled data with weather properties."""
    logger = get_run_logger()
    logger.info("Starting openmeteo_extension step")

    if not input_files:
        logger.warning("No input files provided for openmeteo extension")
        return []

    output_files = []
    for input_file in input_files:
        base_name = os.path.splitext(os.path.basename(input_file))[0]
        identifier = base_name.replace("reconciliated_data_", "", 1)
        output_file = os.path.join(data_directory, output_pattern.format(identifier))

        # Use DockerContainer to run the openmeteo extension container
        container = DockerContainer(
            image="openmeteo-extension:latest",  # Placeholder - replace with actual image
            command=f"python extend.py --input {input_file} --output {output_file} --api-url {api_url} --extender-id {extender_id} --properties {properties}",
            volumes={data_directory: {"bind": data_directory, "mode": "rw"}},
            network="host",
        )
        result = container.run()
        logger.info(f"OpenMeteo extension completed for {input_file}: {result}")

        if os.path.exists(output_file):
            output_files.append(output_file)

    return output_files


@task(retries=1)
def column_extension(
    input_files: list[str],
    api_url: str = "http://column-extension:3000/api/extension",
    id_extender: int = 1,
    properties: str = "property1,property2",
    input_pattern: str = "openmeteo_extended_data_*.json",
    output_pattern: str = "column_extended_data_{}.json",
    data_directory: str = "/app/data",
) -> list[str]:
    """Extend weather-enriched records with additional columns."""
    logger = get_run_logger()
    logger.info("Starting column_extension step")

    if not input_files:
        logger.warning("No input files provided for column extension")
        return []

    output_files = []
    for input_file in input_files:
        base_name = os.path.splitext(os.path.basename(input_file))[0]
        identifier = base_name.replace("openmeteo_extended_data_", "", 1)
        output_file = os.path.join(data_directory, output_pattern.format(identifier))

        # Use DockerContainer to run the column extension container
        container = DockerContainer(
            image="column-extension:latest",  # Placeholder - replace with actual image
            command=f"python extend_columns.py --input {input_file} --output {output_file} --api-url {api_url} --id-extender {id_extender} --properties {properties}",
            volumes={data_directory: {"bind": data_directory, "mode": "rw"}},
            network="host",
        )
        result = container.run()
        logger.info(f"Column extension completed for {input_file}: {result}")

        if os.path.exists(output_file):
            output_files.append(output_file)

    return output_files


@task(retries=1)
def save(
    input_files: list[str],
    input_pattern: str = "column_extended_data_*.json",
    output_filename: str = "final_output.csv",
    data_directory: str = "/app/data",
) -> str:
    """Persist the processed result as a final CSV output."""
    logger = get_run_logger()
    logger.info("Starting save step")

    if not input_files:
        logger.warning("No input files provided for save step")
        return ""

    output_file = os.path.join(data_directory, output_filename)

    # Use DockerContainer to run the save container
    container = DockerContainer(
        image="save:latest",  # Placeholder - replace with actual image
        command=f"python save.py --input-pattern {os.path.join(data_directory, input_pattern)} --output {output_file} --data-directory {data_directory}",
        volumes={data_directory: {"bind": data_directory, "mode": "rw"}},
        network="host",
    )
    result = container.run()
    logger.info(f"Save completed: {result}")

    if os.path.exists(output_file):
        return output_file
    return ""


@flow(name="pipeline_execution_dag")
def pipeline_execution_dag(
    data_directory: str = "/app/data",
    load_and_modify_api_url: str = "http://load-and-modify:3003/api/",
    reconciliation_api_url: str = "http://reconciliation:3000/api/reconciliation",
    openmeteo_api_url: str = "http://openmeteo:3000/api/extension",
    column_extension_api_url: str = "http://column-extension:3000/api/extension",
    dataset_id: int = 2,
    date_column: str = "Fecha_id",
    table_name: str = "JOT_{}",
    reconciliator_id: int = 1,
    column_name: str = "column_to_reconcile",
    extender_id: int = 1,
    weather_properties: str = "temperature,humidity",
    id_extender: int = 1,
    column_properties: str = "property1,property2",
    output_filename: str = "final_output.csv",
):
    """Execute a linear containerized enrichment workflow."""
    logger = get_run_logger()
    logger.info("Starting pipeline_execution_dag flow")

    # Step 1: Load and modify
    table_data_files = load_and_modify(
        api_url=load_and_modify_api_url,
        input_pattern="*.csv",
        output_pattern="table_data_{}.json",
        dataset_id=dataset_id,
        date_column=date_column,
        table_name=table_name,
        data_directory=data_directory,
    )

    # Step 2: Reconciliation
    reconciliated_files = reconciliation(
        input_files=table_data_files,
        api_url=reconciliation_api_url,
        reconciliator_id=reconciliator_id,
        column_name=column_name,
        input_pattern="table_data_*.json",
        output_pattern="reconciliated_data_{}.json",
        data_directory=data_directory,
    )

    # Step 3: OpenMeteo extension
    openmeteo_files = openmeteo_extension(
        input_files=reconciliated_files,
        api_url=openmeteo_api_url,
        extender_id=extender_id,
        properties=weather_properties,
        input_pattern="reconciliated_data_*.json",
        output_pattern="openmeteo_extended_data_{}.json",
        data_directory=data_directory,
    )

    # Step 4: Column extension
    column_extended_files = column_extension(
        input_files=openmeteo_files,
        api_url=column_extension_api_url,
        id_extender=id_extender,
        properties=column_properties,
        input_pattern="openmeteo_extended_data_*.json",
        output_pattern="column_extended_data_{}.json",
        data_directory=data_directory,
    )

    # Step 5: Save
    final_output = save(
        input_files=column_extended_files,
        input_pattern="column_extended_data_*.json",
        output_filename=output_filename,
        data_directory=data_directory,
    )

    logger.info(f"Pipeline completed. Final output: {final_output}")
    return final_output


if __name__ == "__main__":
    pipeline_execution_dag()