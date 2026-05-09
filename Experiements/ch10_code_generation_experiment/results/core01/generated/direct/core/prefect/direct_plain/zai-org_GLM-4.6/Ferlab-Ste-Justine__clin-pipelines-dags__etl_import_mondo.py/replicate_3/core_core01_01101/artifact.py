import os
import json
import requests
import subprocess
from typing import Dict, Any, Optional
from prefect import flow, task


@task
def params_validate(color: str) -> Dict[str, Any]:
    """Validate pipeline parameters."""
    if not color:
        raise ValueError("Color parameter is required")
    return {"color": color}


@task
def download_mondo_terms() -> Dict[str, Any]:
    """Download Mondo OBO file from GitHub releases."""
    # Get latest release from GitHub API
    api_url = "https://api.github.com/repos/monarch-initiative/mondo/releases/latest"
    response = requests.get(api_url)
    response.raise_for_status()
    release_data = response.json()
    
    # Find the OBO file in release assets
    obo_asset = None
    for asset in release_data.get("assets", []):
        if asset.get("name", "").endswith(".obo"):
            obo_asset = asset
            break
    
    if not obo_asset:
        raise ValueError("No OBO file found in latest release")
    
    # Download the file
    download_url = obo_asset["browser_download_url"]
    obo_response = requests.get(download_url)
    obo_response.raise_for_status()
    
    # Save to local file
    filename = "mondo.obo"
    with open(filename, "wb") as f:
        f.write(obo_response.content)
    
    return {
        "file": filename,
        "version": release_data["tag_name"],
        "metadata": {"mondo.obo.version": release_data["tag_name"]}
    }


@task
def normalized_mondo_terms(
    mondo_file: str,
    version: str,
    spark_class: str = "bio.ferlab.HPOMain",
    spark_config: str = "config-etl-medium",
    k8s_context: str = "ETL",
    exclude_root: str = "MONDO:0700096"
) -> Dict[str, Any]:
    """Normalize Mondo terms using Spark processing."""
    # Simulate Spark job execution via container
    env = os.getenv("ENV", "dev")
    bucket = f"cqgc-{env}-app-datalake"
    
    # In a real implementation, this would submit a Spark job
    # For now, we simulate the processing
    cmd = [
        "spark-submit",
        "--class", spark_class,
        "--master", "k8s://https://kubernetes.default.svc",
        "--conf", f"spark.kubernetes.context={k8s_context}",
        "--conf", f"spark.kubernetes.namespace=etl",
        "--conf", f"spark.kubernetes.container.image=spark:{spark_config}",
        "--", mondo_file, "--exclude-root", exclude_root
    ]
    
    # Simulate execution (in real implementation, use subprocess.run)
    print(f"Running Spark job: {' '.join(cmd)}")
    
    # Return processed data location
    return {
        "processed_data": f"{bucket}/public/mondo_terms",
        "version": version
    }


@task
def index_mondo_terms(
    processed_data: str,
    version: str,
    spark_class: str = "bio.ferlab.clin.etl.es.Indexer",
    spark_config: str = "config-etl-singleton",
    index_name: str = "mondo",
    index_type: str = "mondo_terms"
) -> Dict[str, Any]:
    """Index normalized Mondo terms to Elasticsearch."""
    env = os.getenv("ENV", "dev")
    config_file = f"config/{env}.conf"
    
    # Simulate Spark job for indexing
    cmd = [
        "spark-submit",
        "--class", spark_class,
        "--master", "k8s://https://kubernetes.default.svc",
        "--conf", f"spark.kubernetes.container.image=spark:{spark_config}",
        "--", processed_data, "--index-name", index_name,
        "--index-type", index_type, "--config", config_file
    ]
    
    # Simulate execution
    print(f"Running indexing job: {' '.join(cmd)}")
    
    return {
        "index": index_name,
        "version": version
    }


@task
def publish_mondo(
    index: str,
    version: str,
    color: str
) -> Dict[str, Any]:
    """Publish indexed Mondo data."""
    # Simulate publishing step
    print(f"Publishing Mondo index {index} with version {version} using color {color}")
    
    return {
        "published_data": f"Published Mondo index {index}",
        "version": version,
        "color": color
    }


@task
def send_slack_notification(message: str) -> None:
    """Send completion notification to Slack."""
    # In real implementation, use Slack webhook
    webhook_url = os.getenv("SLACK_WEBHOOK_URL")
    if webhook_url:
        payload = {"text": message}
        response = requests.post(webhook_url, json=payload)
        response.raise_for_status()
    else:
        print(f"Slack notification: {message}")


@flow(name="etl_import_mondo")
def etl_import_mondo(color: str = "blue") -> Dict[str, Any]:
    """
    ETL pipeline for importing Mondo ontology data.
    Downloads Mondo OBO file, normalizes terms using Spark, 
    indexes to Elasticsearch, publishes results, and sends notification.
    """
    # Step 1: Validate parameters
    params = params_validate.submit(color)
    
    # Step 2: Download Mondo terms
    download_result = download_mondo_terms.submit()
    
    # Step 3: Normalize Mondo terms (depends on download)
    normalize_result = normalized_mondo_terms.submit(
        mondo_file=download_result.result()["file"],
        version=download_result.result()["version"]
    )
    
    # Step 4: Index Mondo terms (depends on normalization)
    index_result = index_mondo_terms.submit(
        processed_data=normalize_result.result()["processed_data"],
        version=normalize_result.result()["version"]
    )
    
    # Step 5: Publish Mondo data (depends on indexing)
    publish_result = publish_mondo.submit(
        index=index_result.result()["index"],
        version=index_result.result()["version"],
        color=params.result()["color"]
    )
    
    # Step 6: Send notification (depends on publish)
    final_result = publish_result.result()
    notification_message = (
        f"Mondo ETL pipeline completed successfully!\n"
        f"Version: {final_result['version']}\n"
        f"Index: {final_result['published_data']}\n"
        f"Color: {final_result['color']}"
    )
    send_slack_notification.submit(notification_message)
    
    return final_result


if __name__ == "__main__":
    # For manual execution - scheduling would be configured via deployment
    etl_import_mondo(color="blue")