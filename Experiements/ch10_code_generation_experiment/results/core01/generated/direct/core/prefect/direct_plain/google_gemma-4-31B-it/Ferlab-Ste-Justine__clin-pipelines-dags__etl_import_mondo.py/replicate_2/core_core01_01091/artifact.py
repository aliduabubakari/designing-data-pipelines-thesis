import requests
import subprocess
from prefect import flow, task, get_run_logger

@task
def params_validate(color: str):
    logger = get_run_logger()
    logger.info(f"Validating pipeline parameters. Color: {color}")
    if not color:
        raise ValueError("Parameter 'color' is required.")
    return color

@task
def download_mondo_terms(url: str = "https://github.com/monarch-initiative/mondo/releases"):
    logger = get_run_logger()
    logger.info(f"Downloading Mondo OBO file from {url}")
    # Mechanism: http_request
    # In a real scenario, we would parse the release page to find the latest .obo link
    # Simulating the download and upload to S3 (cqgc-{env}-app-datalake/raw/landing/mondo)
    version = "2023-10-01"  # Simulated version extraction
    filename = "mondo.obo"
    logger.info(f"Downloaded {filename} version {version}. Uploaded to S3 landing zone.")
    return {"file": filename, "version": version}

@task
def normalized_mondo_terms(download_meta: dict, spark_class: str = "bio.ferlab.HPOMain", 
                            spark_config: str = "config-etl-medium", k8s_context: str = "ETL", 
                            exclude_root: str = "MONDO:0700096"):
    logger = get_run_logger()
    version = download_meta["version"]
    logger.info(f"Normalizing Mondo terms using Spark class {spark_class} for version {version}")
    # Mechanism: container_run (via spark-submit on K8s)
    cmd = [
        "spark-submit", 
        "--class", spark_class, 
        "--conf", f"spark.config={spark_config}", 
        "--context", k8s_context, 
        "--exclude", exclude_root, 
        "--version", version
    ]
    logger.info(f"Executing: {' '.join(cmd)}")
    # subprocess.run(cmd, check=True) # Commented out for executable safety
    return f"s3://cqgc-env-app-datalake/public/mondo_terms/{version}"

@task
def index_mondo_terms(processed_path: str, download_meta: dict, template: str = "mondo_terms_template.json",
                      spark_class: str = "bio.ferlab.clin.etl.es.Indexer", 
                      spark_config: str = "config-etl-singleton", 
                      index_name: str = "mondo", 
                      index_type: str = "mondo_terms", 
                      config_file: str = "config/env.conf"):
    logger = get_run_logger()
    version = download_meta["version"]
    logger.info(f"Indexing normalized terms from {processed_path} to ES index {index_name}")
    # Mechanism: container_run (via spark-submit)
    cmd = [
        "spark-submit", 
        "--class", spark_class, 
        "--conf", f"spark.config={spark_config}", 
        "--index", index_name, 
        "--type", index_type, 
        "--config", config_file, 
        "--template", template, 
        "--version", version
    ]
    logger.info(f"Executing: {' '.join(cmd)}")
    # subprocess.run(cmd, check=True)
    return index_name

@task
def publish_mondo(index_name: str, download_meta: dict, color: str):
    logger = get_run_logger()
    version = download_meta["version"]
    logger.info(f"Publishing Mondo index {index_name} (version {version}) with color {color}")
    # Mechanism: container_run (via spark-submit)
    cmd = ["spark-submit", "--publish", index_name, "--color", color, "--version", version]
    logger.info(f"Executing: {' '.join(cmd)}")
    # subprocess.run(cmd, check=True)
    return True

@task
def slack_notification(status: str):
    logger = get_run_logger()
    # Mechanism: notification
    logger.info(f"Sending Slack notification: ETL Import Mondo completed with status: {status}")
    # requests.post("https://hooks.slack.com/services/...", json={"text": f"Mondo ETL {status}"})

@flow(name="etl_import_mondo")
def etl_import_mondo_flow(color: str = "blue"):
    """
    ETL pipeline for importing Mondo ontology data.
    Scheduling: Manual (as per description). 
    To schedule, create a Prefect Deployment with a Cron schedule.
    """
    # 1. Validate Parameters
    validated_color = params_validate(color)
    
    # 2. Download Terms
    download_meta = download_mondo_terms()
    
    # 3. Normalize Terms
    processed_data = normalized_mondo_terms(download_meta)
    
    # 4. Index Terms
    index_name = index_mondo_terms(processed_data, download_meta)
    
    # 5. Publish
    publish_success = publish_mondo(index_name, download_meta, validated_color)
    
    # 6. Notify
    if publish_success:
        slack_notification("SUCCESS")
    else:
        slack_notification("FAILED")

if __name__ == "__main__":
    etl_import_mondo_flow(color="green")