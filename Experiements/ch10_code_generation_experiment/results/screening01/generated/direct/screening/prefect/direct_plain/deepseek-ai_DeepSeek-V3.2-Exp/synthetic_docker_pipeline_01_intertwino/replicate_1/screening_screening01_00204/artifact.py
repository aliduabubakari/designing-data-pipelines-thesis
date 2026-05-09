import asyncio
import subprocess
import json
from pathlib import Path
from typing import List, Optional
from prefect import flow, task
from prefect_docker import DockerContainer
from prefect.blocks.system import Secret
from prefect.logging import get_run_logger


@task(retries=1, retry_delay_seconds=5)
def load_and_modify_task(
    api_url: str,
    input_pattern: str,
    output_pattern: str,
    dataset_id: int,
    date_column: str,
    table_name: str,
    data_directory: str = "/app/data"
) -> List[str]:
    """
    Load CSV files and reshape them into intermediate table-data representation.
    Uses container_run mechanism.
    """
    logger = get_run_logger()
    
    # Build container command
    cmd = [
        "docker", "run", "--rm",
        "-v", f"{data_directory}:/data",
        "load-and-modify-image:latest",
        "python", "-c",
        f"""
import requests
import json
import glob
import os

api_url = "{api_url}"
input_pattern = "{input_pattern}"
output_pattern = "{output_pattern}"
dataset_id = {dataset_id}
date_column = "{date_column}"
table_name = "{table_name}"
data_dir = "/data"

# Find input files
input_files = glob.glob(os.path.join(data_dir, input_pattern))
output_files = []

for input_file in input_files:
    with open(input_file, 'r') as f:
        csv_content = f.read()
    
    # Call load-and-modify API
    response = requests.post(
        f"{{api_url}}/process",
        json={{
            "csv_content": csv_content,
            "dataset_id": dataset_id,
            "date_column": date_column,
            "table_name": table_name.format(os.path.basename(input_file).split('.')[0])
        }}
    )
    response.raise_for_status()
    
    result = response.json()
    output_filename = output_pattern.format(os.path.basename(input_file).split('.')[0])
    output_path = os.path.join(data_dir, output_filename)
    
    with open(output_path, 'w') as f:
        json.dump(result, f)
    
    output_files.append(output_filename)

print(json.dumps(output_files))
        """
    ]
    
    logger.info(f"Running load_and_modify container with command: {' '.join(cmd[:6])}...")
    
    try:
        result = subprocess.run(
            cmd,
            capture_output=True,
            text=True,
            check=True
        )
        
        output_files = json.loads(result.stdout.strip())
        logger.info(f"Generated {len(output_files)} table_data files")
        return output_files
        
    except subprocess.CalledProcessError as e:
        logger.error(f"Container execution failed: {e.stderr}")
        raise
    except json.JSONDecodeError as e:
        logger.error(f"Failed to parse container output: {e}")
        raise


@task(retries=1, retry_delay_seconds=5)
def reconciliation_task(
    api_url: str,
    reconciliator_id: int,
    column_name: str,
    input_pattern: str,
    output_pattern: str,
    data_directory: str = "/app/data"
) -> List[str]:
    """
    Reconcile values through the reconciliation service.
    Uses container_run mechanism.
    """
    logger = get_run_logger()
    
    # Build container command
    cmd = [
        "docker", "run", "--rm",
        "-v", f"{data_directory}:/data",
        "reconciliation-image:latest",
        "python", "-c",
        f"""
import requests
import json
import glob
import os

api_url = "{api_url}"
reconciliator_id = {reconciliator_id}
column_name = "{column_name}"
input_pattern = "{input_pattern}"
output_pattern = "{output_pattern}"
data_dir = "/data"

# Find input files
input_files = glob.glob(os.path.join(data_dir, input_pattern))
output_files = []

for input_file in input_files:
    with open(input_file, 'r') as f:
        table_data = json.load(f)
    
    # Call reconciliation API
    response = requests.post(
        f"{{api_url}}/reconcile",
        json={{
            "data": table_data,
            "reconciliator_id": reconciliator_id,
            "column_name": column_name
        }}
    )
    response.raise_for_status()
    
    result = response.json()
    base_name = os.path.basename(input_file).replace('table_data_', '').replace('.json', '')
    output_filename = output_pattern.format(base_name)
    output_path = os.path.join(data_dir, output_filename)
    
    with open(output_path, 'w') as f:
        json.dump(result, f)
    
    output_files.append(output_filename)

print(json.dumps(output_files))
        """
    ]
    
    logger.info(f"Running reconciliation container with command: {' '.join(cmd[:6])}...")
    
    try:
        result = subprocess.run(
            cmd,
            capture_output=True,
            text=True,
            check=True
        )
        
        output_files = json.loads(result.stdout.strip())
        logger.info(f"Generated {len(output_files)} reconciliated_data files")
        return output_files
        
    except subprocess.CalledProcessError as e:
        logger.error(f"Container execution failed: {e.stderr}")
        raise
    except json.JSONDecodeError as e:
        logger.error(f"Failed to parse container output: {e}")
        raise


@task(retries=1, retry_delay_seconds=5)
def openmeteo_extension_task(
    api_url: str,
    extender_id: int,
    properties: str,
    input_pattern: str,
    output_pattern: str,
    data_directory: str = "/app/data"
) -> List[str]:
    """
    Enrich reconciled data with weather properties.
    Uses container_run mechanism.
    """
    logger = get_run_logger()
    
    # Build container command
    cmd = [
        "docker", "run", "--rm",
        "-v", f"{data_directory}:/data",
        "openmeteo-image:latest",
        "python", "-c",
        f"""
import requests
import json
import glob
import os

api_url = "{api_url}"
extender_id = {extender_id}
properties = "{properties}"
input_pattern = "{input_pattern}"
output_pattern = "{output_pattern}"
data_dir = "/data"

# Find input files
input_files = glob.glob(os.path.join(data_dir, input_pattern))
output_files = []

for input_file in input_files:
    with open(input_file, 'r') as f:
        reconciliated_data = json.load(f)
    
    # Call OpenMeteo extension API
    response = requests.post(
        f"{{api_url}}/extend",
        json={{
            "data": reconciliated_data,
            "extender_id": extender_id,
            "properties": properties.split(',')
        }}
    )
    response.raise_for_status()
    
    result = response.json()
    base_name = os.path.basename(input_file).replace('reconciliated_data_', '').replace('.json', '')
    output_filename = output_pattern.format(base_name)
    output_path = os.path.join(data_dir, output_filename)
    
    with open(output_path, 'w') as f:
        json.dump(result, f)
    
    output_files.append(output_filename)

print(json.dumps(output_files))
        """
    ]
    
    logger.info(f"Running openmeteo_extension container with command: {' '.join(cmd[:6])}...")
    
    try:
        result = subprocess.run(
            cmd,
            capture_output=True,
            text=True,
            check=True
        )
        
        output_files = json.loads(result.stdout.strip())
        logger.info(f"Generated {len(output_files)} openmeteo_extended_data files")
        return output_files
        
    except subprocess.CalledProcessError as e:
        logger.error(f"Container execution failed: {e.stderr}")
        raise
    except json.JSONDecodeError as e:
        logger.error(f"Failed to parse container output: {e}")
        raise


@task(retries=1, retry_delay_seconds=5)
def column_extension_task(
    api_url: str,
    id_extender: int,
    properties: str,
    input_pattern: str,
    output_pattern: str,
    data_directory: str = "/app/data"
) -> List[str]:
    """
    Extend the weather-enriched records with additional columns.
    Uses container_run mechanism.
    """
    logger = get_run_logger()
    
    # Build container command
    cmd = [
        "docker", "run", "--rm",
        "-v", f"{data_directory}:/data",
        "column-extension-image:latest",
        "python", "-c",
        f"""
import requests
import json
import glob
import os

api_url = "{api_url}"
id_extender = {id_extender}
properties = "{properties}"
input_pattern = "{input_pattern}"
output_pattern = "{output_pattern}"
data_dir = "/data"

# Find input files
input_files = glob.glob(os.path.join(data_dir, input_pattern))
output_files = []

for input_file in input_files:
    with open(input_file, 'r') as f:
        openmeteo_data = json.load(f)
    
    # Call column extension API
    response = requests.post(
        f"{{api_url}}/extend",
        json={{
            "data": openmeteo_data,
            "id_extender": id_extender,
            "properties": properties.split(',')
        }}
    )
    response.raise_for_status()
    
    result = response.json()
    base_name = os.path.basename(input_file).replace('openmeteo_extended_data_', '').replace('.json', '')
    output_filename = output_pattern.format(base_name)
    output_path = os.path.join(data_dir, output_filename)
    
    with open(output_path, 'w') as f:
        json.dump(result, f)
    
    output_files.append(output_filename)

print(json.dumps(output_files))
        """
    ]
    
    logger.info(f"Running column_extension container with command: {' '.join(cmd[:6])}...")
    
    try:
        result = subprocess.run(
            cmd,
            capture_output=True,
            text=True,
            check=True
        )
        
        output_files = json.loads(result.stdout.strip())
        logger.info(f"Generated {len(output_files)} column_extended_data files")
        return output_files
        
    except subprocess.CalledProcessError as e:
        logger.error(f"Container execution failed: {e.stderr}")
        raise
    except json.JSONDecodeError as e:
        logger.error(f"Failed to parse container output: {e}")
        raise


@task(retries=1, retry_delay_seconds=5)
def save_task(
    input_pattern: str,
    output_filename: str,
    data_directory: str = "/app/data"
) -> str:
    """
    Persist the processed result as a final CSV output.
    Uses container_run mechanism.
    """
    logger = get_run_logger()
    
    # Build container command
    cmd = [
        "docker", "run", "--rm",
        "-v", f"{data_directory}:/data",
        "save-image:latest",
        "python", "-c",
        f"""
import json
import glob
import os
import pandas as pd

input_pattern = "{input_pattern}"
output_filename = "{output_filename}"
data_dir = "/data"

# Find input files
input_files = glob.glob(os.path.join(data_dir, input_pattern))
all_data = []

for input_file in input_files:
    with open(input_file, 'r') as f:
        data = json.load(f)
    all_data.extend(data)

# Convert to DataFrame and save as CSV
if all_data:
    df = pd.DataFrame(all_data)
    output_path = os.path.join(data_dir, output_filename)
    df.to_csv(output_path, index=False)
    print(output_filename)
else:
    print("")
        """
    ]
    
    logger.info(f"Running save container with command: {' '.join(cmd[:6])}...")
    
    try:
        result = subprocess.run(
            cmd,
            capture_output=True,
            text=True,
            check=True
        )
        
        output_file = result.stdout.strip()
        if output_file:
            logger.info(f"Generated final output: {output_file}")
            return output_file
        else:
            logger.warning("No data to save")
            return ""
            
    except subprocess.CalledProcessError as e:
        logger.error(f"Container execution failed: {e.stderr}")
        raise


@flow(name="pipeline_execution_dag", retries=0)
def pipeline_execution_dag(
    data_directory: str = "/app/data"
) -> str:
    """
    Main pipeline flow for containerized semantic enrichment.
    Executes linear containerized enrichment workflow.
    """
    logger = get_run_logger()
    logger.info("Starting Containerized Semantic Enrichment Pipeline")
    
    # Step 1: Load and modify CSV files
    logger.info("Step 1: Loading and modifying CSV files")
    table_data_files = load_and_modify_task(
        api_url="http://load-and-modify:3003/api/",
        input_pattern="*.csv",
        output_pattern="table_data_{}.json",
        dataset_id=2,
        date_column="Fecha_id",
        table_name="JOT_{}",
        data_directory=data_directory
    )
    
    # Step 2: Reconciliation
    logger.info("Step 2: Reconciling values")
    reconciliated_files = reconciliation_task(
        api_url="http://reconciliation:3000/api/reconciliation",
        reconciliator_id=1,
        column_name="column_to_reconcile",
        input_pattern="table_data_*.json",
        output_pattern="reconciliated_data_{}.json",
        data_directory=data_directory
    )
    
    # Step 3: OpenMeteo weather enrichment
    logger.info("Step 3: Enriching with weather properties")
    openmeteo_files = openmeteo_extension_task(
        api_url="http://openmeteo:3000/api/extension",
        extender_id=1,
        properties="temperature,humidity",
        input_pattern="reconciliated_data_*.json",
        output_pattern="openmeteo_extended_data_{}.json",
        data_directory=data_directory
    )
    
    # Step 4: Column extension
    logger.info("Step 4: Extending with additional columns")
    column_extended_files = column_extension_task(
        api_url="http://column-extension:3000/api/extension",
        id_extender=1,
        properties="property1,property2",
        input_pattern="openmeteo_extended_data_*.json",
        output_pattern="column_extended_data_{}.json",
        data_directory=data_directory
    )
    
    # Step 5: Save final CSV output
    logger.info("Step 5: Saving final CSV output")
    final_output = save_task(
        input_pattern="column_extended_data_*.json",
        output_filename="final_output.csv",
        data_directory=data_directory
    )
    
    logger.info(f"Pipeline completed. Final output: {final_output}")
    return final_output


if __name__ == "__main__":
    # Manual execution - for scheduled deployment, use Prefect deployment configuration
    # Example: prefect deploy --name semantic-enrichment --cron "0 2 * * *"
    pipeline_execution_dag()