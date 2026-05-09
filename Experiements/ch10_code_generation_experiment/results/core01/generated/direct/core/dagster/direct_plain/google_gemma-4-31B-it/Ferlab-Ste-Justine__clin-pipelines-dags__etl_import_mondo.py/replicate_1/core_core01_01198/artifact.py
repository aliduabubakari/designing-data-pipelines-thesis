import logging
import subprocess
import requests
from dagster import op, job, Config, Out

class PipelineConfig(Config):
    env: str = "dev"
    color: str = "blue"
    s3_bucket: str = "cqgc-dev-app-datalake"

@op
def params_validate(config: PipelineConfig):
    """Validate pipeline parameters."""
    logging.info(f"Validating parameters for env: {config.env}, color: {config.color}")
    if not config.color:
        raise ValueError("Parameter 'color' is required.")
    return config.color

@op
def download_mondo_terms():
    """Download Mondo OBO file from GitHub releases and upload to S3."""
    url = "https://github.com/monarch-initiative/mondo/releases"
    logging.info(f"Downloading Mondo OBO from {url}")
    # Mocking the download and version extraction
    version = "2023-10-01"
    filename = "mondo.obo"
    logging.info(f"Downloaded {filename} version {version}")
    return {"filename": filename, "version": version}

@op
def normalized_mondo_terms(config: PipelineConfig, download_meta: dict):
    """Normalize Mondo terms using Spark processing via container run."""
    version = download_meta["version"]
    logging.info(f"Normalizing Mondo terms version {version} using Spark")
    
    # Mechanism: container_run (simulated via subprocess/shell for the spark-submit)
    spark_cmd = [
        "spark-submit",
        "--class", "bio.ferlab.HPOMain",
        "--conf", "spark.config=config-etl-medium",
        "--conf", "k8s.context=ETL",
        "--conf", "exclude_root=MONDO:0700096",
        f"--version={version}"
    ]
    logging.info(f"Executing: {' '.join(spark_cmd)}")
    # subprocess.run(spark_cmd, check=True) # Commented out for executable safety
    
    output_path = f"public/mondo_terms"
    return output_path

@op
def index_mondo_terms(config: PipelineConfig, processed_data: str, download_meta: dict):
    """Index normalized Mondo terms to Elasticsearch using Spark."""
    version = download_meta["version"]
    logging.info(f"Indexing {processed_data} to Elasticsearch for version {version}")
    
    # Mechanism: container_run
    spark_cmd = [
        "spark-submit",
        "--class", "bio.ferlab.clin.etl.es.Indexer",
        "--conf", "spark.config=config-etl-singleton",
        "--conf", f"index_name=mondo",
        "--conf", f"index_type=mondo_terms",
        "--conf", f"config_file=config/{config.env}.conf",
        f"--input={processed_data}",
        f"--version={version}"
    ]
    logging.info(f"Executing: {' '.join(spark_cmd)}")
    # subprocess.run(spark_cmd, check=True)
    
    return "mondo_index"

@op
def publish_mondo(config: PipelineConfig, index_name: str, download_meta: dict):
    """Publish indexed Mondo data."""
    version = download_meta["version"]
    logging.info(f"Publishing index {index_name} for version {version} with color {config.color}")
    
    # Mechanism: container_run
    spark_cmd = [
        "spark-submit",
        "--class", "bio.ferlab.clin.etl.Publisher",
        f"--color={config.color}",
        f"--index={index_name}",
        f"--version={version}"
    ]
    logging.info(f"Executing: {' '.join(spark_cmd)}")
    # subprocess.run(spark_cmd, check=True)
    
    return True

@op
def slack():
    """Send completion notification to Slack."""
    # Mechanism: notification / http_request
    webhook_url = "https://hooks.slack.com/services/T000/B000/XXXX"
    payload = {"text": "ETL Import Mondo pipeline completed successfully."}
    logging.info(f"Sending Slack notification: {payload['text']}")
    try:
        # requests.post(webhook_url, json=payload, timeout=10)
        pass
    except Exception as e:
        logging.error(f"Failed to send Slack notification: {e}")

@job
def etl_import_mondo():
    # 1. Validate Params
    color = params_validate()
    
    # 2. Download
    download_meta = download_mondo_terms()
    
    # 3. Normalize (Depends on download)
    processed_data = normalized_mondo_terms(download_meta)
    
    # 4. Index (Depends on normalization and download metadata)
    index_name = index_mondo_terms(processed_data, download_meta)
    
    # 5. Publish (Depends on indexing and download metadata)
    publish_status = publish_mondo(index_name, download_meta)
    
    # 6. Notify (Depends on publish)
    publish_status >> slack()

if __name__ == "__main__":
    etl_import_mondo.execute_in_process()