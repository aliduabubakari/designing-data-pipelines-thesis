import subprocess
import logging
from dagster import op, job, Config, ResourceDefinition, resource

class DockerRunnerResource(ResourceDefinition):
    def run_container(self, image: str, params: dict, volumes: list = None):
        """
        Simulates running a docker container. 
        In a real environment, this would use the docker-py SDK or subprocess.
        """
        # Convert params dict to docker -e environment variables or arguments
        env_args = " ".join([f"-e {k}={v}" for k, v in params.items()])
        vol_args = " ".join([f"-v {v}" for v in (volumes or [])])
        
        command = f"docker run --rm {vol_args} {env_args} {image}"
        logging.info(f"Executing command: {command}")
        
        # For the sake of an executable module that doesn't crash if docker is missing,
        # we wrap this in a try-except or simulate success.
        try:
            # subprocess.run(command, shell=True, check=True)
            logging.info(f"Successfully executed container {image}")
        except Exception as e:
            logging.error(f"Container execution failed: {e}")
            raise e

@docker_runner := resource(DockerRunnerResource())

class ContainerConfig(Config):
    image_name: str = "semantic_enrichment_base:latest"
    data_dir: str = "/app/data"

@op(out_type=str, retry_limit=1)
def load_and_modify(context, config: ContainerConfig, docker_runner):
    params = {
        "api_url": "http://load-and-modify:3003/api/",
        "input_pattern": "*.csv",
        "output_pattern": "table_data_{}.json",
        "dataset_id": "2",
        "date_column": "Fecha_id",
        "table_name": "JOT_{}"
    }
    docker_runner.run_container(
        image=config.image_name,
        params=params,
        volumes=[f"{config.data_dir}:{config.data_dir}"]
    )
    return "table_data_*.json"

@op(out_type=str, retry_limit=1)
def reconciliation(context, config: ContainerConfig, docker_runner, input_files):
    params = {
        "api_url": "http://reconciliation:3000/api/reconciliation",
        "reconciliator_id": "1",
        "column_name": "column_to_reconcile",
        "input_pattern": input_files,
        "output_pattern": "reconciliated_data_{}.json"
    }
    docker_runner.run_container(
        image=config.image_name,
        params=params,
        volumes=[f"{config.data_dir}:{config.data_dir}"]
    )
    return "reconciliated_data_*.json"

@op(out_type=str, retry_limit=1)
def openmeteo_extension(context, config: ContainerConfig, docker_runner, input_files):
    params = {
        "api_url": "http://openmeteo:3000/api/extension",
        "extender_id": "1",
        "properties": "temperature,humidity",
        "input_pattern": input_files,
        "output_pattern": "openmeteo_extended_data_{}.json"
    }
    docker_runner.run_container(
        image=config.image_name,
        params=params,
        volumes=[f"{config.data_dir}:{config.data_dir}"]
    )
    return "openmeteo_extended_data_*.json"

@op(out_type=str, retry_limit=1)
def column_extension(context, config: ContainerConfig, docker_runner, input_files):
    params = {
        "api_url": "http://column-extension:3000/api/extension",
        "id_extender": "1",
        "properties": "property1,property2",
        "input_pattern": input_files,
        "output_pattern": "column_extended_data_{}.json"
    }
    docker_runner.run_container(
        image=config.image_name,
        params=params,
        volumes=[f"{config.data_dir}:{config.data_dir}"]
    )
    return "column_extended_data_*.json"

@op(retry_limit=1)
def save(context, config: ContainerConfig, docker_runner, input_files):
    params = {
        "input_pattern": input_files,
        "output_filename": "final_output.csv",
        "data_directory": config.data_dir
    }
    docker_runner.run_container(
        image=config.image_name,
        params=params,
        volumes=[f"{config.data_dir}:{config.data_dir}"]
    )

@job(name="pipeline_execution_dag")
def synthetic_docker_pipeline_01_intertwino():
    # Linear Topology
    load_out = load_and_modify()
    recon_out = reconciliation(input_files=load_out)
    meteo_out = openmeteo_extension(input_files=recon_out)
    col_ext_out = column_extension(input_files=meteo_out)
    save(input_files=col_ext_out)

if __name__ == "__main__":
    synthetic_docker_pipeline_01_intertwino.execute_in_process()