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
    logging.info(f"Validating parameters. Color: {config.color}, Env: {config.env}")
    if not config.color:
        raise ValueError("Parameter 'color' is required.")
    return config.color

@op
def download_mondo_terms():
    """Download Mondo OBO file from GitHub releases and upload to S3."""
    url = "https://github.com/monarch-initiative/mondo/releases"
    logging.info(f"Requesting Mondo releases from {url}")
    
    # Mocking the download and version extraction
    # In reality, this would use requests to find the latest release and download the .obo file
    version = "2023-10-01" 
    filename = "mondo.obo"
    
    logging.info(f"Downloaded {filename} version {version}. Uploading to S3...")
    return {"version": version, "file": filename}

@op
def normalized_mondo_terms(config: PipelineConfig, download_meta: dict):
    """Normalize Mondo terms using Spark processing via container run."""
    version = download_meta["version"]
    logging.info(f"Starting Spark normalization for version {version}")
    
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
    
    output_path = f"public/mondo_terms/{version}"
    return output_path

@op
def index_mondo_terms(config: PipelineConfig, processed_path: str, download_meta: dict):
    """Index normalized Mondo terms to Elasticsearch via Spark."""
    version = download_meta["version"]
    logging.info(f"Indexing data from {processed_path} to Elasticsearch")
    
    # Mechanism: container_run
    spark_cmd = [
        "spark-submit",
        "--class", "bio.ferlab.clin.etl.es.Indexer",
        "--conf", "spark.config=config-etl-singleton",
        "--conf", f"index_name=mondo",
        "--conf", f"index_type=mondo_terms",
        "--conf", f"config_file=config/{config.env}.conf",
        f"--input={processed_path}",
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
    
    # Mechanism: container_run / spark_job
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
    logging.info("Sending notification to Slack...")
    # requests.post(webhook_url, json=payload) # Commented out for executable safety
    logging.info("Notification sent.")

@job
def etl_import_mondo():
    # Linear Topology
    color = params_validate()
    download_meta = download_mondo_terms()
    
    processed_data = normalized_mondo_terms(download_meta)
    
    index_name = index_mondo_terms(processed_data, download_meta)
    
    publish_status = publish_mondo(index_name, download_meta)
    
    slack().map(lambda _: None) # Trigger slack after publish
    
    # Explicit dependency for slack to ensure it's the final step
    publish_mondo.downstream(slack())

if __name__ == "__main__":
    etl_import_mondo.execute_in_process()