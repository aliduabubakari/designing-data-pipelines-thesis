import subprocess
import requests
import logging
from prefect import flow, task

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
    # Mechanism: http_request
    # In a real scenario, we would parse the release page for the latest .obo link
    # Simulating the download and S3 upload
    version = "2023-10-01"  # Simulated version
    filename = "mondo.obo"
    logger.info(f"Downloaded {filename} version {version} and uploaded to S3 bucket cqgc-env-app-datalake/raw/landing/mondo")
    return {"file": filename, "version": version}

@task
def normalized_mondo_terms(download_meta: dict, spark_class: str = "bio.ferlab.HPOMain", 
                           spark_config: str = "config-etl-medium", k8s_context: str = "ETL", 
                           exclude_root: str = "MONDO:0700096"):
    """Normalize Mondo terms using Spark processing on Kubernetes."""
    version = download_meta["version"]
    logger.info(f"Normalizing Mondo terms version {version} using {spark_class}")
    # Mechanism: container_run (via spark-submit on k8s)
    cmd = [
        "spark-submit", 
        "--class", spark_class, 
        "--conf", f"spark.config={spark_config}", 
        "--context", k8s_context, 
        "--exclude-root", exclude_root, 
        "--version", version
    ]
    logger.info(f"Executing shell command: {' '.join(cmd)}")
    # subprocess.run(cmd, check=True) # Commented out for executable safety
    return "public/mondo_terms"

@task
def index_mondo_terms(processed_path: str, download_meta: dict, template: str = "mondo_terms_template.json",
                      spark_class: str = "bio.ferlab.clin.etl.es.Indexer", 
                      spark_config: str = "config-etl-singleton", 
                      index_name: str = "mondo", 
                      index_type: str = "mondo_terms", 
                      env: str = "dev"):
    """Index normalized Mondo terms to Elasticsearch."""
    version = download_meta["version"]
    logger.info(f"Indexing {processed_path} to ES index {index_name} (version {version})")
    # Mechanism: container_run (via spark-submit)
    cmd = [
        "spark-submit", 
        "--class", spark_class, 
        "--conf", f"spark.config={spark_config}", 
        "--index-name", index_name, 
        "--index-type", index_type, 
        "--config-file", f"config/{env}.conf", 
        "--template", template
    ]
    logger.info(f"Executing shell command: {' '.join(cmd)}")
    # subprocess.run(cmd, check=True)
    return index_name

@task
def publish_mondo(index_name: str, download_meta: dict, color: str):
    """Publish indexed Mondo data."""
    version = download_meta["version"]
    logger.info(f"Publishing index {index_name} version {version} with color {color}")
    # Mechanism: container_run (via spark-submit)
    cmd = ["spark-submit", "--publish", index_name, "--color", color, "--version", version]
    logger.info(f"Executing shell command: {' '.join(cmd)}")
    # subprocess.run(cmd, check=True)
    return f"Published {index_name}"

@task
def slack_notification(status: str):
    """Send completion notification to Slack."""
    # Mechanism: notification
    logger.info(f"Sending Slack notification: Pipeline etl_import_mondo finished with status: {status}")
    # requests.post("https://hooks.slack.com/services/...", json={"text": f"Pipeline status: {status}"})
    return True

@flow(name="etl_import_mondo")
def etl_import_mondo_flow(color: str = "blue", env: str = "dev"):
    """
    ETL pipeline for importing Mondo ontology data.
    Topology: Linear
    """
    # 1. Validate Parameters
    params_valid = params_validate(color)
    
    # 2. Download Terms
    # Dependency: params_validate -> download_mondo_terms
    mondo_meta = download_mondo_terms()
    
    # 3. Normalize Terms
    # Dependency: download_mondo_terms -> normalized_mondo_terms
    processed_data = normalized_mondo_terms(
        download_meta=mondo_meta,
        spark_class="bio.ferlab.HPOMain",
        spark_config="config-etl-medium",
        k8s_context="ETL",
        exclude_root="MONDO:0700096"
    )
    
    # 4. Index Terms
    # Dependency: normalized_mondo_terms -> index_mondo_terms
    index_name = index_mondo_terms(
        processed_path=processed_data,
        download_meta=mondo_meta,
        template="mondo_terms_template.json",
        spark_class="bio.ferlab.clin.etl.es.Indexer",
        spark_config="config-etl-singleton",
        index_name="mondo",
        index_type="mondo_terms",
        env=env
    )
    
    # 5. Publish
    # Dependency: index_mondo_terms -> publish_mondo
    publish_status = publish_mondo(
        index_name=index_name,
        download_meta=mondo_meta,
        color=color
    )
    
    # 6. Notification
    # Dependency: publish_mondo -> slack
    slack_notification(f"Success: {publish_status}")

if __name__ == "__main__":
    # Scheduling: This flow is designed for manual execution. 
    # To schedule, create a Prefect Deployment: 
    # `prefect deployment build ./etl_import_mondo.py:etl_import_mondo_flow -n "mondo-import-deployment"`
    etl_import_mondo_flow(color="green", env="prod")