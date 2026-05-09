from prefect import flow, task
import requests
import subprocess
import logging

# Configure logging
logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)

@task
def params_validate(color: str):
    """Validate pipeline parameters."""
    logger.info(f"Validating parameters. Color: {color}")
    if not color:
        raise ValueError("Parameter 'color' is required.")
    return True

@task
def download_mondo_terms(url: str = "https://github.com/monarch-initiative/mondo/releases"):
    """Download Mondo OBO file from GitHub releases and upload to S3."""
    logger.info(f"Downloading Mondo terms from {url}")
    # Mocking the download and S3 upload process
    version = "2023-10-01"  # Example version extracted from API
    filename = "mondo.obo"
    logger.info(f"Downloaded {filename} version {version} and uploaded to S3 bucket.")
    return {"file": filename, "version": version}

@task
def normalized_mondo_terms(mondo_data: dict, spark_class: str = "bio.ferlab.HPOMain", 
                            spark_config: str = "config-etl-medium", k8s_context: str = "ETL", 
                            exclude_root: str = "MONDO:0700096"):
    """Normalize Mondo terms using Spark processing via container run."""
    version = mondo_data["version"]
    logger.info(f"Running Spark job {spark_class} for version {version} in context {k8s_context}")
    
    # Mechanism: container_run (simulated via shell command to k8s/spark-submit)
    cmd = f"spark-submit --class {spark_class} --conf {spark_config} --exclude {exclude_root}"
    logger.info(f"Executing: {cmd}")
    # subprocess.run(cmd.split(), check=True) # Actual execution
    
    processed_path = "public/mondo_terms"
    return processed_path

@task
def index_mondo_terms(processed_data: str, mondo_data: dict, template: str = "mondo_terms_template.json",
                      spark_class: str = "bio.ferlab.clin.etl.es.Indexer", 
                      spark_config: str = "config-etl-singleton", index_name: str = "mondo", 
                      index_type: str = "mondo_terms", env: str = "prod"):
    """Index normalized Mondo terms to Elasticsearch."""
    version = mondo_data["version"]
    logger.info(f"Indexing {processed_data} to ES index {index_name} (version {version})")
    
    # Mechanism: container_run (simulated via shell command)
    cmd = f"spark-submit --class {spark_class} --conf {spark_config} --index {index_name} --type {index_type} --config config/{env}.conf"
    logger.info(f"Executing: {cmd}")
    # subprocess.run(cmd.split(), check=True)
    
    return index_name

@task
def publish_mondo(index_name: str, mondo_data: dict, color: str):
    """Publish indexed Mondo data."""
    version = mondo_data["version"]
    logger.info(f"Publishing index {index_name} version {version} with color {color}")
    # Logic to alias index or update production pointer
    return f"Published {index_name} version {version}"

@task
def send_slack_notification(status: str):
    """Send completion notification to Slack."""
    # Mechanism: notification
    logger.info(f"Sending Slack notification: Pipeline etl_import_mondo finished with status: {status}")
    # requests.post("https://hooks.slack.com/services/...", json={"text": f"Pipeline status: {status}"})

@flow(name="etl_import_mondo")
def etl_import_mondo_flow(color: str = "blue", env: str = "prod"):
    """
    ETL pipeline for importing Mondo ontology data.
    Scheduling: Manual (as per description). 
    To schedule, create a Prefect Deployment with a Cron schedule.
    """
    # 1. Validate Parameters
    params_ok = params_validate(color)
    
    # 2. Download Terms
    mondo_metadata = download_mondo_terms()
    
    # 3. Normalize Terms (Spark Job)
    processed_data = normalized_mondo_terms(
        mondo_data=mondo_metadata,
        spark_class="bio.ferlab.HPOMain",
        spark_config="config-etl-medium",
        k8s_context="ETL",
        exclude_root="MONDO:0700096"
    )
    
    # 4. Index Terms (Spark Job)
    index_name = index_mondo_terms(
        processed_data=processed_data,
        mondo_data=mondo_metadata,
        env=env
    )
    
    # 5. Publish
    publish_status = publish_mondo(
        index_name=index_name,
        mondo_data=mondo_metadata,
        color=color
    )
    
    # 6. Notification
    send_slack_notification(f"Success: {publish_status}")

if __name__ == "__main__":
    etl_import_mondo_flow(color="green")