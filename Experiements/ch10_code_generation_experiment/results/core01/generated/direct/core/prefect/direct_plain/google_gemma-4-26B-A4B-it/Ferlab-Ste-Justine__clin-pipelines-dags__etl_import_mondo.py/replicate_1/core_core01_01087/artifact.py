import requests
import subprocess
from prefect import flow, task

@task
def params_validate(color: str):
    """Validate pipeline parameters."""
    if not color:
        raise ValueError("Parameter 'color' must be provided.")
    print(f"Parameters validated. Color: {color}")
    return color

@task
def download_mondo_terms(color: str):
    """
    Download Mondo OBO file from GitHub releases and upload to S3.
    Mechanism: http_request + shell_command (simulating S3 upload)
    """
    url = "https://github.com/monarch-initiative/mondo/releases/latest/download/mondo.obo"
    local_filename = "mondo.obo"
    version = "latest" # In a real scenario, parse this from GitHub API headers
    
    print(f"Downloading Mondo OBO from {url}...")
    # Simulating http_request
    # response = requests.get(url)
    # with open(local_filename, 'wb') as f:
    #     f.write(response.content)
    
    # Simulating S3 upload via shell_command
    # s3_path = f"s3://cqgc-{color}-app-datalake/raw/landing/mondo/{local_filename}"
    # subprocess.run(["aws", "s3", "cp", local_filename, s3_path], check=True)
    
    print(f"Successfully downloaded {local_filename} and uploaded to S3.")
    return {"file": local_filename, "version": version}

@task
def normalized_mondo_terms(download_metadata: dict, color: str):
    """
    Normalize Mondo terms using Spark processing.
    Mechanism: container_run (simulating spark_job on K8s)
    """
    version = download_metadata["version"]
    print(f"Starting Spark normalization job for version {version}...")
    
    # Simulating spark_job via container_run/shell_command
    # spark_cmd = (
    #     f"spark-submit --class bio.ferlab.HPOMain "
    #     f"--conf config-etl-medium --context ETL "
    #     f"--exclude-root MONDO:0700096 "
    #     f"s3://cqgc-{color}-app-datalake/raw/landing/mondo/mondo.obo"
    # )
    # subprocess.run(spark_cmd, shell=True, check=True)
    
    output_path = f"s3://cqgc-{color}-app-datalake/public/mondo_terms"
    print(f"Normalization complete. Data stored at {output_path}")
    return {"processed_data": output_path, "version": version}

@task
def index_mondo_terms(normalized_data: dict, color: str):
    """
    Index normalized Mondo terms to Elasticsearch.
    Mechanism: container_run (simulating spark_job)
    """
    version = normalized_data["version"]
    input_data = normalized_data["processed_data"]
    template = "mondo_terms_template.json"
    
    print(f"Indexing version {version} to Elasticsearch...")
    
    # Simulating spark_job
    # spark_cmd = (
    #     f"spark-submit --class bio.ferlab.clin.etl.es.Indexer "
    #     f"--conf config-etl-singleton "
    #     f"--index-name mondo --index-type mondo_terms "
    #     f"--config-file config/{color}.conf "
    #     f"--template {template} "
    #     f"--input {input_data}"
    # )
    # subprocess.run(spark_cmd, shell=True, check=True)
    
    return {"index": "mondo", "version": version}

@task
def publish_mondo(index_metadata: dict, color: str):
    """
    Publish indexed Mondo data.
    Mechanism: container_run (simulating spark_job)
    """
    index = index_metadata["index"]
    version = index_metadata["version"]
    
    print(f"Publishing Mondo index: {index} (version: {version}) with color: {color}")
    
    # Simulating spark_job
    # spark_cmd = f"spark-submit --class bio.ferlab.publish --color {color} --index {index}"
    # subprocess.run(spark_cmd, shell=True, check=True)
    
    return f"Published Mondo index {index} version {version}"

@task
def slack_notification(status_message: str):
    """
    Send completion notification.
    Mechanism: notification
    """
    print(f"Sending Slack notification: {status_message}")
    # In real implementation: requests.post(slack_webhook_url, json={"text": status_message})

@flow(name="etl_import_mondo")
def etl_import_mondo(color: str = "dev"):
    """
    ETL pipeline for importing Mondo ontology data.
    Note: This flow is intended for manual execution (Batch).
    """
    # 1. Validate Params
    validated_color = params_validate(color)
    
    # 2. Download
    download_info = download_mondo_terms(validated_color)
    
    # 3. Normalize
    normalization_info = normalized_mondo_terms(download_info, validated_color)
    
    # 4. Index
    indexing_info = index_mondo_terms(normalization_info, validated_color)
    
    # 5. Publish
    publish_status = publish_mondo(indexing_info, validated_color)
    
    # 6. Notify
    slack_notification(f"Pipeline etl_import_mondo completed successfully: {publish_status}")

if __name__ == "__main__":
    # To schedule this, one would create a Prefect Deployment 
    # with a manual trigger or a Cron schedule.
    etl_import_mondo(color="dev")