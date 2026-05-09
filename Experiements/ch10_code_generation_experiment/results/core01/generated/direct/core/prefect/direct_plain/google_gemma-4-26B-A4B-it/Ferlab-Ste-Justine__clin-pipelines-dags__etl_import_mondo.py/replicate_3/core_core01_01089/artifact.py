from prefect import flow, task
import requests
import subprocess
import logging

# Configure logging
logger = logging.getLogger(__name__)

@task
def params_validate(color: str):
    """Validate pipeline parameters."""
    if not color:
        raise ValueError("Parameter 'color' must be provided.")
    logger.info(f"Parameters validated. Color: {color}")
    return color

@task
def download_mondo_terms():
    """
    Download Mondo OBO file from GitHub releases and upload to S3.
    Mechanism: http_request + shell_command (simulating S3 upload)
    """
    url = "https://github.com/monarch-initiative/mondo/releases"
    # In a real scenario, we would parse the HTML/API to find the latest .obo link
    # For this implementation, we simulate the download and version detection
    logger.info(f"Fetching latest release from {url}")
    
    # Simulated download logic
    mondo_file = "mondo.obo"
    version = "v2023.1.0"  # Simulated version extracted from release
    
    # Simulate shell command for S3 upload: aws s3 cp mondo.obo s3://cqgc-{env}-app-datalake/raw/landing/mondo/
    logger.info(f"Uploading {mondo_file} to S3 bucket cqgc-{env}-app-datalake/raw/landing/mondo/")
    
    return {"file": mondo_file, "version": version}

@task
def normalized_mondo_terms(mondo_metadata: dict):
    """
    Normalize Mondo terms using Spark processing.
    Mechanism: container_run (simulating spark_job via k8s/spark-submit)
    """
    version = mondo_metadata["version"]
    spark_class = "bio.ferlab.HPOMain"
    spark_config = "config-etl-medium"
    k8s_context = "ETL"
    exclude_root = "MONDO:0700096"
    
    logger.info(f"Starting Spark job: {spark_class} with version {version}")
    logger.info(f"Config: {spark_config}, K8s Context: {k8s_context}, Exclude: {exclude_root}")
    
    # Simulate spark-submit command
    cmd = f"spark-submit --class {spark_class} --conf {spark_config} --exclude {exclude_root} ..."
    logger.info(f"Executing: {cmd}")
    
    # Simulated output path
    processed_path = "public/mondo_terms"
    return {"processed_data": processed_path, "version": version}

@task
def index_mondo_terms(normalized_data: dict):
    """
    Index normalized Mondo terms to Elasticsearch.
    Mechanism: container_run (simulating spark_job)
    """
    version = normalized_data["version"]
    processed_data = normalized_data["processed_data"]
    spark_class = "bio.ferlab.clin.etl.es.Indexer"
    spark_config = "config-etl-singleton"
    index_name = "mondo"
    index_type = "mondo_terms"
    template = "mondo_terms_template.json"
    env = "prod" # Defaulting env
    
    logger.info(f"Indexing {processed_data} to Elasticsearch index: {index_name}")
    logger.info(f"Using template: {template} and config: config/{env}.conf")
    
    # Simulate spark-submit for indexing
    cmd = f"spark-submit --class {spark_class} --index {index_name} --type {index_type} ..."
    logger.info(f"Executing: {cmd}")
    
    return {"index": index_name, "version": version}

@task
def publish_mondo(index_info: dict, color: str):
    """
    Publish indexed Mondo data.
    Mechanism: container_run (simulating spark_job)
    """
    index = index_info["index"]
    version = index_info["version"]
    
    logger.info(f"Publishing Mondo index: {index} (Version: {version}) with color: {color}")
    
    # Simulate publishing process
    published_status = "Published Mondo index"
    return published_status

@task
def slack_notification(status: str):
    """
    Send completion notification to Slack.
    Mechanism: notification
    """
    logger.info(f"Sending Slack notification: Pipeline completed with status: {status}")
    # In real implementation, use requests.post(slack_webhook_url, json=payload)
    return True

@flow(name="etl_import_mondo")
def etl_import_mondo(color: str = "blue"):
    """
    ETL pipeline for importing Mondo ontology data.
    Note: This flow is intended for manual execution or scheduled via Prefect Deployment.
    """
    # 1. Validate Parameters
    validated_color = params_validate(color=color)
    
    # 2. Download Mondo Terms
    mondo_metadata = download_mondo_terms()
    
    # 3. Normalize Mondo Terms (Spark)
    normalized_data = normalized_mondo_terms(mondo_metadata)
    
    # 4. Index Mondo Terms (Spark)
    index_info = index_mondo_terms(normalized_data)
    
    # 5. Publish Mondo
    publish_status = publish_mondo(index_info, validated_color)
    
    # 6. Slack Notification
    slack_notification(publish_status)

if __name__ == "__main__":
    # For local execution
    # To schedule this, create a deployment: 
    # prefect deployment build etl_import_mondo.py:etl_import_mondo -n mondo-import-deployment
    etl_import_mondo(color="blue")