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
def download_mondo_terms(color: str):
    """
    Download Mondo OBO file from GitHub releases and upload to S3.
    Mechanism: http_request + shell_command (simulating S3 upload)
    """
    github_url = "https://github.com/monarch-initiative/mondo/releases"
    # In a real scenario, we would parse the HTML/API to find the latest .obo link
    # For this implementation, we simulate the download and version detection
    mondo_file = "mondo.obo"
    version = "v2023.1.0"  # Simulated version extracted from release
    
    logger.info(f"Fetching latest Mondo release from {github_url}")
    # Simulation of http_request
    # response = requests.get(github_url)
    
    logger.info(f"Downloading {mondo_file}...")
    # Simulation of downloading file
    
    logger.info(f"Uploading {mondo_file} to S3 bucket cqgc-{color}-app-datalake/raw/landing/mondo")
    # Simulation of shell_command: aws s3 cp mondo.obo s3://...
    
    return {"file": mondo_file, "version": version}

@task
def normalized_mondo_terms(mondo_metadata: dict, color: str):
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
    
    # Simulation of spark_job execution
    # command = f"spark-submit --class {spark_class} --conf {spark_config} ..."
    
    output_path = f"s3://cqgc-{color}-app-datalake/public/mondo_terms"
    logger.info(f"Normalized data written to {output_path}")
    
    return {"processed_data_path": output_path, "version": version}

@task
def index_mondo_terms(normalized_data: dict, color: str):
    """
    Index normalized Mondo terms to Elasticsearch.
    Mechanism: container_run (simulating spark_job)
    """
    spark_class = "bio.ferlab.clin.etl.es.Indexer"
    spark_config = "config-etl-singleton"
    index_name = "mondo"
    index_type = "mondo_terms"
    config_file = f"config/{color}.conf"
    template = "mondo_terms_template.json"
    
    logger.info(f"Indexing {normalized_data['processed_data_path']} to Elasticsearch index: {index_name}")
    logger.info(f"Using template: {template} and config: {config_file}")
    
    # Simulation of spark_job execution
    # command = f"spark-submit --class {spark_class} --conf {spark_config} ..."
    
    return {"index": index_name, "version": normalized_data["version"]}

@task
def publish_mondo(index_info: dict, color: str):
    """
    Publish indexed Mondo data.
    Mechanism: container_run (simulating spark_job)
    """
    logger.info(f"Publishing Mondo index: {index_info['index']} with color: {color}")
    
    # Simulation of spark_job execution
    # command = f"spark-submit --color {color} ..."
    
    return f"Published Mondo index {index_info['index']} version {index_info['version']}"

@task
def slack_notification(status_message: str):
    """
    Send completion notification to Slack.
    Mechanism: notification
    """
    logger.info(f"Sending Slack notification: {status_message}")
    # In production, this would use a webhook or Slack SDK
    # requests.post(slack_webhook_url, json={"text": status_message})
    return True

@flow(name="etl_import_mondo")
def etl_import_mondo(color: str = "dev"):
    """
    ETL pipeline for importing Mondo ontology data.
    
    Note: This flow is designed for batch execution. 
    Deployment scheduling should be configured via Prefect Cloud/Server 
    (e.g., using a Cron schedule or a specific time interval).
    """
    
    # 1. Validate Parameters
    validated_color = params_validate(color)
    
    # 2. Download Mondo Terms
    mondo_metadata = download_mondo_terms(validated_color)
    
    # 3. Normalize Mondo Terms (Spark)
    normalized_data = normalized_mondo_terms(mondo_metadata, validated_color)
    
    # 4. Index to Elasticsearch (Spark)
    index_info = index_mondo_terms(normalized_data, validated_color)
    
    # 5. Publish Mondo
    publication_result = publish_mondo(index_info, validated_color)
    
    # 6. Slack Notification
    slack_notification(f"ETL Mondo Import Successful: {publication_result}")

if __name__ == "__main__":
    # Local execution with default color 'dev'
    etl_import_mondo(color="dev")