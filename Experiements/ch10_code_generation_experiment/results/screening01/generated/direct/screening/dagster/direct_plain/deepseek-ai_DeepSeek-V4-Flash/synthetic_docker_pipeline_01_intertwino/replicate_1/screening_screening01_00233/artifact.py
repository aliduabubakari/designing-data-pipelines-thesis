import json
import os
import subprocess
import tempfile
from pathlib import Path
from typing import Any, Dict, List, Optional

import requests
from dagster import (
    AssetMaterialization,
    Config,
    Failure,
    MetadataValue,
    OpExecutionContext,
    Output,
    job,
    op,
)


class ContainerRunConfig(Config):
    """Configuration for container run operations."""
    image: str = "python:3.10-slim"
    command: List[str] = ["python", "-c", "print('container executed')"]
    volumes: List[str] = []
    network: str = "bridge"
    remove: bool = True


class LoadAndModifyConfig(Config):
    """Configuration for load_and_modify step."""
    api_url: str = "http://load-and-modify:3003/api/"
    input_pattern: str = "*.csv"
    output_pattern: str = "table_data_{}.json"
    dataset_id: int = 2
    date_column: str = "Fecha_id"
    table_name: str = "JOT_{}"
    data_directory: str = "/app/data"


class ReconciliationConfig(Config):
    """Configuration for reconciliation step."""
    api_url: str = "http://reconciliation:3000/api/reconciliation"
    reconciliator_id: int = 1
    column_name: str = "column_to_reconcile"
    input_pattern: str = "table_data_*.json"
    output_pattern: str = "reconciliated_data_{}.json"
    data_directory: str = "/app/data"


class OpenMeteoExtensionConfig(Config):
    """Configuration for openmeteo_extension step."""
    api_url: str = "http://openmeteo:3000/api/extension"
    extender_id: int = 1
    properties: str = "temperature,humidity"
    input_pattern: str = "reconciliated_data_*.json"
    output_pattern: str = "openmeteo_extended_data_{}.json"
    data_directory: str = "/app/data"


class ColumnExtensionConfig(Config):
    """Configuration for column_extension step."""
    api_url: str = "http://column-extension:3000/api/extension"
    id_extender: int = 1
    properties: str = "property1,property2"
    input_pattern: str = "openmeteo_extended_data_*.json"
    output_pattern: str = "column_extended_data_{}.json"
    data_directory: str = "/app/data"


class SaveConfig(Config):
    """Configuration for save step."""
    input_pattern: str = "column_extended_data_*.json"
    output_filename: str = "final_output.csv"
    data_directory: str = "/app/data"


def run_container(
    image: str,
    command: List[str],
    volumes: Optional[List[str]] = None,
    network: str = "bridge",
    remove: bool = True,
    environment: Optional[Dict[str, str]] = None,
) -> str:
    """Run a Docker container and return stdout."""
    docker_cmd = ["docker", "run"]
    if remove:
        docker_cmd.append("--rm")
    docker_cmd.extend(["--network", network])
    
    if volumes:
        for volume in volumes:
            docker_cmd.extend(["-v", volume])
    
    if environment:
        for key, value in environment.items():
            docker_cmd.extend(["-e", f"{key}={value}"])
    
    docker_cmd.append(image)
    docker_cmd.extend(command)
    
    result = subprocess.run(
        docker_cmd,
        capture_output=True,
        text=True,
        check=False,
    )
    
    if result.returncode != 0:
        raise Failure(
            description=f"Container execution failed: {result.stderr}",
            metadata={"exit_code": result.returncode, "stderr": result.stderr},
        )
    
    return result.stdout


def find_files(directory: str, pattern: str) -> List[str]:
    """Find files matching pattern in directory."""
    path = Path(directory)
    return [str(f) for f in path.glob(pattern)]


def read_json_file(filepath: str) -> Dict[str, Any]:
    """Read JSON file and return contents."""
    with open(filepath, "r") as f:
        return json.load(f)


def write_json_file(filepath: str, data: Dict[str, Any]) -> None:
    """Write JSON data to file."""
    with open(filepath, "w") as f:
        json.dump(data, f, indent=2)


@op(config_schema=LoadAndModifyConfig, retries=1)
def load_and_modify(context: OpExecutionContext) -> Output[Dict[str, Any]]:
    """Load CSV files and reshape them into intermediate table-data representation."""
    config = context.op_config
    
    # Find input CSV files
    csv_files = find_files(config.data_directory, config.input_pattern)
    if not csv_files:
        raise Failure(
            description=f"No CSV files found matching pattern {config.input_pattern}",
            metadata={"directory": config.data_directory},
        )
    
    # Process each CSV file
    output_files = []
    for csv_file in csv_files:
        base_name = Path(csv_file).stem
        output_file = os.path.join(
            config.data_directory,
            config.output_pattern.format(base_name),
        )
        
        # Run container with load-and-modify logic
        command = [
            "python",
            "-c",
            f"""
import json
import csv
import sys

# Simulate load and modify operation
input_file = '{csv_file}'
output_file = '{output_file}'
dataset_id = {config.dataset_id}
date_column = '{config.date_column}'
table_name = '{config.table_name}'

# Read CSV and create table data
table_data = {{
    "dataset_id": dataset_id,
    "table_name": table_name,
    "date_column": date_column,
    "records": []
}}

with open(input_file, 'r') as f:
    reader = csv.DictReader(f)
    for row in reader:
        table_data["records"].append(row)

with open(output_file, 'w') as f:
    json.dump(table_data, f, indent=2)

print(f"Processed {{input_file}} -> {{output_file}}")
""",
        ]
        
        volumes = [f"{config.data_directory}:{config.data_directory}"]
        
        stdout = run_container(
            image="python:3.10-slim",
            command=command,
            volumes=volumes,
            network="bridge",
        )
        
        output_files.append(output_file)
        context.log.info(f"Container output: {stdout}")
    
    # Yield materialization for output files
    for output_file in output_files:
        yield AssetMaterialization(
            asset_key=f"table_data_{Path(output_file).stem}",
            description=f"Generated table data file: {output_file}",
            metadata={"filepath": MetadataValue.path(output_file)},
        )
    
    yield Output(
        value={"output_files": output_files, "data_directory": config.data_directory},
        metadata={"num_files": len(output_files), "files": output_files},
    )


@op(config_schema=ReconciliationConfig, retries=1)
def reconciliation(context: OpExecutionContext, input_data: Dict[str, Any]) -> Output[Dict[str, Any]]:
    """Reconcile values through the reconciliation service."""
    config = context.op_config
    data_directory = input_data.get("data_directory", config.data_directory)
    
    # Find input files
    input_files = find_files(data_directory, config.input_pattern)
    if not input_files:
        raise Failure(
            description=f"No input files found matching pattern {config.input_pattern}",
            metadata={"directory": data_directory},
        )
    
    # Process each input file
    output_files = []
    for input_file in input_files:
        base_name = Path(input_file).stem
        output_file = os.path.join(
            data_directory,
            config.output_pattern.format(base_name),
        )
        
        # Run container with reconciliation logic
        command = [
            "python",
            "-c",
            f"""
import json
import sys

# Simulate reconciliation operation
input_file = '{input_file}'
output_file = '{output_file}'
api_url = '{config.api_url}'
reconciliator_id = {config.reconciliator_id}
column_name = '{config.column_name}'

# Read input data
with open(input_file, 'r') as f:
    data = json.load(f)

# Simulate reconciliation (in real scenario, would call API)
reconciled_data = {{
    "reconciliator_id": reconciliator_id,
    "column_name": column_name,
    "original_data": data,
    "reconciled_records": data.get("records", [])
}}

with open(output_file, 'w') as f:
    json.dump(reconciled_data, f, indent=2)

print(f"Reconciled {{input_file}} -> {{output_file}}")
""",
        ]
        
        volumes = [f"{data_directory}:{data_directory}"]
        
        stdout = run_container(
            image="python:3.10-slim",
            command=command,
            volumes=volumes,
            network="bridge",
        )
        
        output_files.append(output_file)
        context.log.info(f"Container output: {stdout}")
    
    # Yield materialization for output files
    for output_file in output_files:
        yield AssetMaterialization(
            asset_key=f"reconciliated_data_{Path(output_file).stem}",
            description=f"Generated reconciled data file: {output_file}",
            metadata={"filepath": MetadataValue.path(output_file)},
        )
    
    yield Output(
        value={"output_files": output_files, "data_directory": data_directory},
        metadata={"num_files": len(output_files), "files": output_files},
    )


@op(config_schema=OpenMeteoExtensionConfig, retries=1)
def openmeteo_extension(context: OpExecutionContext, input_data: Dict[str, Any]) -> Output[Dict[str, Any]]:
    """Enrich reconciled data with weather properties."""
    config = context.op_config
    data_directory = input_data.get("data_directory", config.data_directory)
    
    # Find input files
    input_files = find_files(data_directory, config.input_pattern)
    if not input_files:
        raise Failure(
            description=f"No input files found matching pattern {config.input_pattern}",
            metadata={"directory": data_directory},
        )
    
    # Process each input file
    output_files = []
    for input_file in input_files:
        base_name = Path(input_file).stem
        output_file = os.path.join(
            data_directory,
            config.output_pattern.format(base_name),
        )
        
        # Run container with OpenMeteo extension logic
        command = [
            "python",
            "-c",
            f"""
import json
import sys

# Simulate OpenMeteo weather enrichment
input_file = '{input_file}'
output_file = '{output_file}'
api_url = '{config.api_url}'
extender_id = {config.extender_id}
properties = '{config.properties}'

# Read input data
with open(input_file, 'r') as f:
    data = json.load(f)

# Simulate weather enrichment (in real scenario, would call OpenMeteo API)
weather_data = {{
    "extender_id": extender_id,
    "properties": properties.split(","),
    "original_data": data,
    "weather_enriched_records": data.get("reconciled_records", data.get("records", []))
}}

with open(output_file, 'w') as f:
    json.dump(weather_data, f, indent=2)

print(f"Enriched with weather {{input_file}} -> {{output_file}}")
""",
        ]
        
        volumes = [f"{data_directory}:{data_directory}"]
        
        stdout = run_container(
            image="python:3.10-slim",
            command=command,
            volumes=volumes,
            network="bridge",
        )
        
        output_files.append(output_file)
        context.log.info(f"Container output: {stdout}")
    
    # Yield materialization for output files
    for output_file in output_files:
        yield AssetMaterialization(
            asset_key=f"openmeteo_extended_data_{Path(output_file).stem}",
            description=f"Generated weather-enriched data file: {output_file}",
            metadata={"filepath": MetadataValue.path(output_file)},
        )
    
    yield Output(
        value={"output_files": output_files, "data_directory": data_directory},
        metadata={"num_files": len(output_files), "files": output_files},
    )


@op(config_schema=ColumnExtensionConfig, retries=1)
def column_extension(context: OpExecutionContext, input_data: Dict[str, Any]) -> Output[Dict[str, Any]]:
    """Extend the weather-enriched records with additional columns."""
    config = context.op_config
    data_directory = input_data.get("data_directory", config.data_directory)
    
    # Find input files
    input_files = find_files(data_directory, config.input_pattern)
    if not input_files:
        raise Failure(
            description=f"No input files found matching pattern {config.input_pattern}",
            metadata={"directory": data_directory},
        )
    
    # Process each input file
    output_files = []
    for input_file in input_files:
        base_name = Path(input_file).stem
        output_file = os.path.join(
            data_directory,
            config.output_pattern.format(base_name),
        )
        
        # Run container with column extension logic
        command = [
            "python",
            "-c",
            f"""
import json
import sys

# Simulate column extension operation
input_file = '{input_file}'
output_file = '{output_file}'
api_url = '{config.api_url}'
id_extender = {config.id_extender}
properties = '{config.properties}'

# Read input data
with open(input_file, 'r') as f:
    data = json.load(f)

# Simulate column extension (in real scenario, would call API)
extended_data = {{
    "id_extender": id_extender,
    "properties": properties.split(","),
    "original_data": data,
    "extended_records": data.get("weather_enriched_records", data.get("records", []))
}}

with open(output_file, 'w') as f:
    json.dump(extended_data, f, indent=2)

print(f"Extended columns {{input_file}} -> {{output_file}}")
""",
        ]
        
        volumes = [f"{data_directory}:{data_directory}"]
        
        stdout = run_container(
            image="python:3.10-slim",
            command=command,
            volumes=volumes,
            network="bridge",
        )
        
        output_files.append(output_file)
        context.log.info(f"Container output: {stdout}")
    
    # Yield materialization for output files
    for output_file in output_files:
        yield AssetMaterialization(
            asset_key=f"column_extended_data_{Path(output_file).stem}",
            description=f"Generated column-extended data file: {output_file}",
            metadata={"filepath": MetadataValue.path(output_file)},
        )
    
    yield Output(
        value={"output_files": output_files, "data_directory": data_directory},
        metadata={"num_files": len(output_files), "files": output_files},
    )


@op(config_schema=SaveConfig, retries=1)
def save(context: OpExecutionContext, input_data: Dict[str, Any]) -> Output[str]:
    """Persist the processed result as a final CSV output."""
    config = context.op_config
    data_directory = input_data.get("data_directory", config.data_directory)
    
    # Find input files
    input_files = find_files(data_directory, config.input_pattern)
    if not input_files:
        raise Failure(
            description=f"No input files found matching pattern {config.input_pattern}",
            metadata={"directory": data_directory},
        )
    
    output_file = os.path.join(data_directory, config.output_filename)
    
    # Run container with save logic
    command = [
        "python",
        "-c",
        f"""
import json
import csv
import sys

# Simulate save operation
input_files = {json.dumps(input_files)}
output_file = '{output_file}'

all_records = []
for input_file in input_files:
    with open(input_file, 'r') as f:
        data = json.load(f)
    
    # Extract records from the data structure
    records = data.get("extended_records", data.get("records", []))
    all_records.extend(records)

# Write to CSV
if all_records:
    fieldnames = list(all_records[0].keys())
    with open(output_file, 'w', newline='') as f:
        writer = csv.DictWriter(f, fieldnames=fieldnames)
        writer.writeheader()
        writer.writerows(all_records)

print(f"Saved {{len(all_records)}} records to {{output_file}}")
""",
    ]
    
    volumes = [f"{data_directory}:{data_directory}"]
    
    stdout = run_container(
        image="python:3.10-slim",
        command=command,
        volumes=volumes,
        network="bridge",
    )
    
    context.log.info(f"Container output: {stdout}")
    
    # Yield materialization for output file
    yield AssetMaterialization(
        asset_key="final_output",
        description=f"Final CSV output: {output_file}",
        metadata={
            "filepath": MetadataValue.path(output_file),
            "num_input_files": len(input_files),
        },
    )
    
    yield Output(
        value=output_file,
        metadata={"output_file": output_file, "num_records": "unknown"},
    )


@job
def pipeline_execution_dag():
    """Containerized Semantic Enrichment Pipeline."""
    load_result = load_and_modify()
    reconciliation_result = reconciliation(load_result)
    openmeteo_result = openmeteo_extension(reconciliation_result)
    column_result = column_extension(openmeteo_result)
    save(column_result)


if __name__ == "__main__":
    result = pipeline_execution_dag.execute_in_process()
    print(f"Pipeline execution completed with status: {result.success}")