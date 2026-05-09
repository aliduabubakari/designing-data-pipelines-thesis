from dagster import op, job, Config, Output, IOManager, AssetExecutionContext
import requests
import subprocess
import logging

class MondoPipelineConfig(Config):
    color: str = "blue"
    env: str = "dev"
    github_url: str = "https://github.com/monarch-initiative/mondo/releases"
    s3_bucket: str = "cqgc-{env}-app-datalake"

@op
def params_validate(config: MondoPipelineConfig) -> str:
    """Validate pipeline parameters."""
    if not config.color:
        raise ValueError("Color parameter must be provided.")
    logging.info(f"Parameters validated with color: {config.color}")
    return config.color

@op
def download_mondo_terms(config: MondoPipelineConfig, color: str) -> dict:
    """Download Mondo OBO file from GitHub releases and upload to S3."""
    # Mechanism: http_request
    logging.info(f"Fetching Mondo releases from {config.github_url}")
    # Mocking the download and versioning logic
    version = "v2023.1.0"
    local_filename = "mondo.obo"
    
    # In a real scenario, we would use requests to get the file
    # response = requests.get(f"{config.github_url}/download/mondo.obo")
    
    logging.info(f"Downloaded {local_filename} version {version}")
    logging.info(f"Uploading to {config.s3_bucket.format(env=config.env)}/raw/landing/mondo")
    
    return {
        "file_path": local_filename,
        "version": version
    }

@op
def normalized_mondo_terms(config: MondoPipelineConfig, download_metadata: dict) -> str:
    """Normalize Mondo terms using Spark processing."""
    # Mechanism: spark_job (simulated via shell/container command)
    version = download_metadata["version"]
    spark_class = "bio.ferlab.HPOMain"
    spark_config = "config-etl-medium"
    k8s_context = "ETL"
    exclude_root = "MONDO:0700096"
    
    output_path = f"public/mondo_terms"
    
    cmd = (
        f"spark-submit --class {spark_class} "
        f"--conf {spark_config} --context {k8s_context} "
        f"--exclude {exclude_root} "
        f"input=mondo-base.obo version={version} output={output_path}"
    )
    
    logging.info(f"Executing Spark Job: {cmd}")
    # subprocess.run(cmd, check=True) # Simulated
    
    return output_path

@op
def index_mondo_terms(config: MondoPipelineConfig, processed_data_path: str, download_metadata: dict) -> str:
    """Index normalized Mondo terms to Elasticsearch."""
    # Mechanism: spark_job
    version = download_metadata["version"]
    spark_class = "bio.ferlab.clin.etl.es.Indexer"
    spark_config = "config-etl-singleton"
    index_name = "mondo"
    index_type = "mondo_terms"
    template = "mondo_terms_template.json"
    conf_file = f"config/{config.env}.conf"

    cmd = (
        f"spark-submit --class {spark_class} "
        f"--conf {spark_config} "
        f"input={processed_data_path} version={version} template={template} "
        f"index={index_name} type={index_type} config={conf_file}"
    )
    
    logging.info(f"Executing Indexing Spark Job: {cmd}")
    # subprocess.run(cmd, check=True) # Simulated
    
    return index_name

@op
def publish_mondo(config: MondoPipelineConfig, index_name: str, download_metadata: dict) -> str:
    """Publish indexed Mondo data."""
    # Mechanism: spark_job
    version = download_metadata["version"]
    color = config.color
    
    cmd = (
        f"spark-submit --class bio.ferlab.publish "
        f"index={index_name} version={version} color={color}"
    )
    
    logging.info(f"Executing Publish Spark Job: {cmd}")
    # subprocess.run(cmd, check=True) # Simulated
    
    return f"Published Mondo index: {index_name}"

@op
def slack(publish_status: str):
    """Send completion notification."""
    # Mechanism: notification
    message = f"ETL Mondo Pipeline Completed Successfully. Status: {publish_status}"
    logging.info(f"Sending Slack Notification: {message}")
    # In real life: requests.post(slack_webhook_url, json={"text": message})

@job
def etl_import_mondo(config: MondoPipelineConfig):
    """ETL pipeline for importing Mondo ontology data."""
    color = params_validate(config)
    metadata = download_mondo_terms(config, color)
    processed_path = normalized_mondo_terms(config, metadata)
    index_name = index_mondo_terms(config, processed_path, metadata)
    publish_status = publish_mondo(config, index_name, metadata)
    slack(publish_status)

if __name__ == "__main__":
    # Local execution
    etl_import_mondo.execute_in_process()