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
    logging.info(f"Parameters validated. Color: {config.color}, Env: {config.env}")
    return config.color

@op
def download_mondo_terms(config: MondoPipelineConfig, color: str) -> dict:
    """Download Mondo OBO file from GitHub releases and upload to S3."""
    # Mechanism: http_request
    logging.info(f"Fetching Mondo releases from {config.github_url}")
    # Mocking the download and versioning logic
    version = "v2023.1.0"
    local_file = "mondo.obo"
    s3_path = f"s3://{config.s3_bucket.format(env=config.env)}/raw/landing/mondo/{local_file}"
    
    logging.info(f"Downloaded {version} to {local_file}. Uploading to {s3_path}")
    
    return {
        "file": local_file,
        "version": version,
        "s3_path": s3_path
    }

@op
def normalized_mondo_terms(config: MondoPipelineConfig, download_metadata: dict) -> str:
    """Normalize Mondo terms using Spark processing."""
    # Mechanism: spark_job (simulated via shell/container command)
    version = download_metadata["version"]
    input_file = "mondo-base.obo"
    output_path = f"s3://{config.s3_bucket.format(env=config.env)}/public/mondo_terms"
    
    spark_cmd = (
        f"spark-submit --class bio.ferlab.HPOMain "
        f"--conf spark_config=config-etl-medium "
        f"--context ETL "
        f"--exclude_root=MONDO:0700096 "
        f"{input_file} {output_path} {version}"
    )
    
    logging.info(f"Executing Spark Job: {spark_cmd}")
    # In a real environment, this would trigger a K8s Spark job
    return output_path

@op
def index_mondo_terms(config: MondoPipelineConfig, processed_data_path: str, download_metadata: dict) -> str:
    """Index normalized Mondo terms to Elasticsearch."""
    # Mechanism: spark_job
    version = download_metadata["version"]
    template = "mondo_terms_template.json"
    index_name = "mondo"
    
    spark_cmd = (
        f"spark-submit --class bio.ferlab.clin.etl.es.Indexer "
        f"--conf spark_config=config-etl-singleton "
        f"--index_name={index_name} "
        f"--index_type=mondo_terms "
        f"--config_file=config/{config.env}.conf "
        f"--template={template} "
        f"{processed_data_path} {version}"
    )
    
    logging.info(f"Executing Indexing Spark Job: {spark_cmd}")
    return index_name

@op
def publish_mondo(config: MondoPipelineConfig, index_name: str, color: str) -> str:
    """Publish indexed Mondo data."""
    # Mechanism: spark_job
    logging.info(f"Publishing index {index_name} with color profile {color}")
    spark_cmd = f"spark-submit --publish --index {index_name} --color {color}"
    logging.info(f"Executing: {spark_cmd}")
    return f"Published {index_name}"

@op
def slack(status_message: str):
    """Send completion notification."""
    # Mechanism: notification
    logging.info(f"Sending Slack notification: {status_message}")
    # Mocking slack webhook call
    # requests.post(slack_webhook_url, json={"text": status_message})

@job
def etl_import_mondo(config: MondoPipelineConfig):
    color = params_validate(config)
    metadata = download_mondo_terms(config, color)
    processed_path = normalized_mondo_terms(config, metadata)
    index_name = index_mondo_terms(config, processed_path, metadata)
    publish_status = publish_mondo(config, index_name, color)
    slack(f"ETL Mondo Import Completed: {publish_status}")

if __name__ == "__main__":
    # Local execution
    etl_import_mondo.execute_in_process()