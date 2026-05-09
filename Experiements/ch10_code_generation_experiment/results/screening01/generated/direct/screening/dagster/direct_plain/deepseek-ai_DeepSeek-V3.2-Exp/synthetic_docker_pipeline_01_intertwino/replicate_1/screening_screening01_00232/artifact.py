import os
import subprocess
import json
from typing import List, Dict, Any
from dagster import op, job, RetryPolicy, Field, String, get_dagster_logger

logger = get_dagster_logger()

class ContainerRunner:
    """Resource for running containerized operations."""
    
    def __init__(self, docker_socket: str = "unix://var/run/docker.sock"):
        self.docker_socket = docker_socket
    
    def run_container(self, image: str, command: List[str], volumes: Dict[str, str], 
                     environment: Dict[str, str], network: str = "bridge") -> str:
        """Run a Docker container and return its output."""
        docker_cmd = [
            "docker", "run",
            "--rm",
            f"--network={network}",
        ]
        
        # Add volume mounts
        for host_path, container_path in volumes.items():
            docker_cmd.extend(["-v", f"{host_path}:{container_path}"])
        
        # Add environment variables
        for key, value in environment.items():
            docker_cmd.extend(["-e", f"{key}={value}"])
        
        docker_cmd.append(image)
        docker_cmd.extend(command)
        
        logger.info(f"Running container command: {' '.join(docker_cmd)}")
        
        try:
            result = subprocess.run(
                docker_cmd,
                capture_output=True,
                text=True,
                check=True
            )
            return result.stdout
        except subprocess.CalledProcessError as e:
            logger.error(f"Container execution failed: {e.stderr}")
            raise

@op(
    config_schema={
        "api_url": Field(String, default_value="http://load-and-modify:3003/api/"),
        "input_pattern": Field(String, default_value="*.csv"),
        "output_pattern": Field(String, default_value="table_data_{}.json"),
        "dataset_id": Field(String, default_value="2"),
        "date_column": Field(String, default_value="Fecha_id"),
        "table_name": Field(String, default_value="JOT_{}"),
        "data_directory": Field(String, default_value="/app/data"),
        "container_image": Field(String, default_value="load-and-modify:latest")
    },
    retry_policy=RetryPolicy(max_retries=1)
)
def load_and_modify(context):
    """Load CSV files and reshape them into table-data representation."""
    config = context.op_config
    data_dir = config["data_directory"]
    
    # Find input CSV files
    import glob
    csv_files = glob.glob(os.path.join(data_dir, config["input_pattern"]))
    logger.info(f"Found {len(csv_files)} CSV files to process")
    
    # For each CSV file, run container processing
    outputs = []
    for i, csv_file in enumerate(csv_files):
        command = [
            "process",
            "--input", csv_file,
            "--output", os.path.join(data_dir, config["output_pattern"].format(i)),
            "--dataset-id", config["dataset_id"],
            "--date-column", config["date_column"],
            "--table-name", config["table_name"].format(i),
            "--api-url", config["api_url"]
        ]
        
        # Create container runner
        runner = ContainerRunner()
        runner.run_container(
            image=config["container_image"],
            command=command,
            volumes={data_dir: "/app/data"},
            environment={},
            network="host"
        )
        
        output_file = os.path.join(data_dir, config["output_pattern"].format(i))
        outputs.append(output_file)
    
    return outputs

@op(
    config_schema={
        "api_url": Field(String, default_value="http://reconciliation:3000/api/reconciliation"),
        "reconciliator_id": Field(String, default_value="1"),
        "column_name": Field(String, default_value="column_to_reconcile"),
        "input_pattern": Field(String, default_value="table_data_*.json"),
        "output_pattern": Field(String, default_value="reconciliated_data_{}.json"),
        "data_directory": Field(String, default_value="/app/data"),
        "container_image": Field(String, default_value="reconciliation:latest")
    },
    retry_policy=RetryPolicy(max_retries=1)
)
def reconciliation(context, input_files):
    """Reconcile values through the reconciliation service."""
    config = context.op_config
    data_dir = config["data_directory"]
    
    outputs = []
    for i, input_file in enumerate(input_files):
        command = [
            "reconcile",
            "--input", input_file,
            "--output", os.path.join(data_dir, config["output_pattern"].format(i)),
            "--reconciliator-id", config["reconciliator_id"],
            "--column-name", config["column_name"],
            "--api-url", config["api_url"]
        ]
        
        runner = ContainerRunner()
        runner.run_container(
            image=config["container_image"],
            command=command,
            volumes={data_dir: "/app/data"},
            environment={},
            network="host"
        )
        
        output_file = os.path.join(data_dir, config["output_pattern"].format(i))
        outputs.append(output_file)
    
    return outputs

@op(
    config_schema={
        "api_url": Field(String, default_value="http://openmeteo:3000/api/extension"),
        "extender_id": Field(String, default_value="1"),
        "properties": Field(String, default_value="temperature,humidity"),
        "input_pattern": Field(String, default_value="reconciliated_data_*.json"),
        "output_pattern": Field(String, default_value="openmeteo_extended_data_{}.json"),
        "data_directory": Field(String, default_value="/app/data"),
        "container_image": Field(String, default_value="openmeteo-extension:latest")
    },
    retry_policy=RetryPolicy(max_retries=1)
)
def openmeteo_extension(context, input_files):
    """Enrich reconciled data with weather properties."""
    config = context.op_config
    data_dir = config["data_directory"]
    
    outputs = []
    for i, input_file in enumerate(input_files):
        command = [
            "extend",
            "--input", input_file,
            "--output", os.path.join(data_dir, config["output_pattern"].format(i)),
            "--extender-id", config["extender_id"],
            "--properties", config["properties"],
            "--api-url", config["api_url"]
        ]
        
        runner = ContainerRunner()
        runner.run_container(
            image=config["container_image"],
            command=command,
            volumes={data_dir: "/app/data"},
            environment={},
            network="host"
        )
        
        output_file = os.path.join(data_dir, config["output_pattern"].format(i))
        outputs.append(output_file)
    
    return outputs

@op(
    config_schema={
        "api_url": Field(String, default_value="http://column-extension:3000/api/extension"),
        "id_extender": Field(String, default_value="1"),
        "properties": Field(String, default_value="property1,property2"),
        "input_pattern": Field(String, default_value="openmeteo_extended_data_*.json"),
        "output_pattern": Field(String, default_value="column_extended_data_{}.json"),
        "data_directory": Field(String, default_value="/app/data"),
        "container_image": Field(String, default_value="column-extension:latest")
    },
    retry_policy=RetryPolicy(max_retries=1)
)
def column_extension(context, input_files):
    """Extend weather-enriched records with additional columns."""
    config = context.op_config
    data_dir = config["data_directory"]
    
    outputs = []
    for i, input_file in enumerate(input_files):
        command = [
            "extend-columns",
            "--input", input_file,
            "--output", os.path.join(data_dir, config["output_pattern"].format(i)),
            "--id-extender", config["id_extender"],
            "--properties", config["properties"],
            "--api-url", config["api_url"]
        ]
        
        runner = ContainerRunner()
        runner.run_container(
            image=config["container_image"],
            command=command,
            volumes={data_dir: "/app/data"},
            environment={},
            network="host"
        )
        
        output_file = os.path.join(data_dir, config["output_pattern"].format(i))
        outputs.append(output_file)
    
    return outputs

@op(
    config_schema={
        "input_pattern": Field(String, default_value="column_extended_data_*.json"),
        "output_filename": Field(String, default_value="final_output.csv"),
        "data_directory": Field(String, default_value="/app/data"),
        "container_image": Field(String, default_value="save-processor:latest")
    },
    retry_policy=RetryPolicy(max_retries=1)
)
def save(context, input_files):
    """Persist processed result as final CSV output."""
    config = context.op_config
    data_dir = config["data_directory"]
    output_path = os.path.join(data_dir, config["output_filename"])
    
    # Create a list file with all input files
    list_file = os.path.join(data_dir, "input_files.txt")
    with open(list_file, "w") as f:
        for input_file in input_files:
            f.write(f"{input_file}\n")
    
    command = [
        "save",
        "--input-list", list_file,
        "--output", output_path,
        "--data-directory", data_dir
    ]
    
    runner = ContainerRunner()
    runner.run_container(
        image=config["container_image"],
        command=command,
        volumes={data_dir: "/app/data"},
        environment={},
        network="host"
    )
    
    # Clean up temporary file
    os.remove(list_file)
    
    logger.info(f"Final output saved to: {output_path}")
    return output_path

@job
def pipeline_execution_dag():
    """Containerized Semantic Enrichment Pipeline"""
    # Linear workflow
    table_data = load_and_modify()
    reconciled_data = reconciliation(table_data)
    weather_data = openmeteo_extension(reconciled_data)
    extended_data = column_extension(weather_data)
    save(extended_data)

if __name__ == "__main__":
    # Execute the pipeline locally
    result = pipeline_execution_dag.execute_in_process()