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
    return config.color

@op
def download_mondo_terms(color: str, config: PipelineConfig):
    """Download Mondo OBO file from GitHub releases and upload to S3."""
    url = "https://github.com/monarch-initiative/mondo/releases"
    logging.info(f"Downloading Mondo OBO from {url}")
    
    # Mocking the download and S3 upload process
    version = "2023-10-01" 
    filename = "mondo.obo"
    s3_path = f"s3://{config.s3_bucket}/raw/landing/mondo/{filename}"
    
    logging.info(f"File {filename} version {version} uploaded to {s3_path}")
    return {"version": version, "file_path": s3_path}

@op
def normalized_mondo_terms(download_meta: dict, config: PipelineConfig):
    """Normalize Mondo terms using Spark processing via container run."""
    version = download_meta["version"]
    input_file = download_meta["file_path"]
    output_path = f"s3://{config.s3_bucket}/public/mondo_terms"
    
    # Mechanism: container_run (simulated via subprocess/shell for Spark submit)
    spark_cmd = [
        "spark-submit",
        "--class", "bio.ferlab.HPOMain",
        "--conf", "spark.config=config-etl-medium",
        "--conf", "k8s.context=ETL",
        "--conf", "exclude_root=MONDO:0700096",
        f"--input={input_file}",
        f"--version={version}",
        f"--output={output_path}"
    ]
    logging.info(f"Executing Spark Normalization: {' '.join(spark_cmd)}")
    # subprocess.run(spark_cmd, check=True) # Commented out for executable safety
    
    return output_path

@op
def index_mondo_terms(processed_data: str, download_meta: dict, config: PipelineConfig):
    """Index normalized Mondo terms to Elasticsearch via Spark."""
    version = download_meta["version"]
    template = "mondo_terms_template.json"
    
    # Mechanism: container_run (simulated via subprocess/shell for Spark submit)
    spark_cmd = [
        "spark-submit",
        "--class", "bio.ferlab.clin.etl.es.Indexer",
        "--conf", "spark.config=config-etl-singleton",
        f"--index_name=mondo",
        f"--index_type=mondo_terms",
        f"--config_file=config/{config.env}.conf",
        f"--input={processed_data}",
        f"--version={version}",
        f"--template={template}"
    ]
    logging.info(f"Executing Spark Indexing: {' '.join(spark_cmd)}")
    # subprocess.run(spark_cmd, check=True)
    
    return "mondo_index"

@op
def publish_mondo(index_name: str, download_meta: dict, color: str):
    """Publish indexed Mondo data."""
    version = download_meta["version"]
    logging.info(f"Publishing index {index_name} version {version} with color {color}")
    
    # Mechanism: container_run (simulated)
    publish_cmd = ["publish-tool", "--index", index_name, "--color", color]
    logging.info(f"Executing Publish: {' '.join(publish_cmd)}")
    
    return f"Published {index_name}"

@op
def slack(publish_status: str):
    """Send completion notification to Slack."""
    # Mechanism: notification / http_request
    webhook_url = "https://hooks.slack.com/services/T000/B000/XXXX"
    payload = {"text": f"ETL Import Mondo completed successfully: {publish_status}"}
    
    logging.info(f"Sending Slack notification: {payload['text']}")
    try:
        # requests.post(webhook_url, json=payload, timeout=10)
        pass
    except Exception as e:
        logging.error(f"Failed to send Slack notification: {e}")

@job
def etl_import_mondo():
    # 1. Validate params
    color = params_validate()
    
    # 2. Download
    download_meta = download_mondo_terms(color)
    
    # 3. Normalize
    processed_data = normalized_mondo_terms(download_meta)
    
    # 4. Index
    index_name = index_mondo_terms(processed_data, download_meta)
    
    # 5. Publish
    publish_status = publish_mondo(index_name, download_meta, color)
    
    # 6. Notify
    slack(publish_status)

if __name__ == "__main__":
    etl_import_mondo().execute_in_process()