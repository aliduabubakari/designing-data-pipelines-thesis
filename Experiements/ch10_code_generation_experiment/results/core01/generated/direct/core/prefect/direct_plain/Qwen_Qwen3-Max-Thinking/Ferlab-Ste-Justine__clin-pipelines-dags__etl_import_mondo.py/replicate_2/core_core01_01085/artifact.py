from prefect import flow, task
import requests
import os
import subprocess
import time
from typing import Optional


@task
def params_validate(color: str) -> str:
    """Validate pipeline parameters."""
    if not color:
        raise ValueError("Parameter 'color' is required")
    return color


@task
def download_mondo_terms() -> dict:
    """Download Mondo OBO file from GitHub releases and determine version."""
    # Fetch latest release info
    response = requests.get(
        "https://api.github.com/repos/monarch-initiative/mondo/releases/latest"
    )
    response.raise_for_status()
    release_data = response.json()
    version = release_data["tag_name"]
    
    # Find OBO asset
    obo_url = None
    for asset in release_data["assets"]:
        if asset["name"] == "mondo-base.obo":
            obo_url = asset["browser_download_url"]
            break
    if not obo_url:
        raise FileNotFoundError("mondo-base.obo not found in latest release")
    
    # Download file
    obo_response = requests.get(obo_url)
    obo_response.raise_for_status()
    with open("mondo.obo", "wb") as f:
        f.write(obo_response.content)
    
    return {"version": version, "file_path": "mondo.obo"}


@task
def normalized_mondo_terms(download_result: dict, color: str) -> str:
    """Normalize Mondo terms using Spark."""
    version = download_result["version"]
    file_path = download_result["file_path"]
    
    # Simulate Spark job execution via shell command
    cmd = [
        "spark-submit",
        "--class", "bio.ferlab.HPOMain",
        "--conf", "spark.kubernetes.context=ETL",
        "--conf", "spark.executor.instances=4",
        f"--exclude-root=MONDO:0700096",
        "etl.jar",
        "--input", file_path,
        "--output", f"cqgc-{color}-app-datalake/public/mondo_terms",
        "--version", version
    ]
    result = subprocess.run(cmd, capture_output=True, text=True)
    if result.returncode != 0:
        raise RuntimeError(f"Normalization failed: {result.stderr}")
    
    return f"cqgc-{color}-app-datalake/public/mondo_terms"


@task
def index_mondo_terms(normalized_path: str, download_result: dict, color: str) -> str:
    """Index normalized Mondo terms to Elasticsearch."""
    version = download_result["version"]
    
    # Simulate Spark indexing job
    cmd = [
        "spark-submit",
        "--class", "bio.ferlab.clin.etl.es.Indexer",
        "--conf", "spark.executor.instances=1",
        "indexer.jar",
        "--input", normalized_path,
        "--index-name", "mondo",
        "--index-type", "mondo_terms",
        "--config-file", f"config/{color}.conf",
        "--version", version
    ]
    result = subprocess.run(cmd, capture_output=True, text=True)
    if result.returncode != 0:
        raise RuntimeError(f"Indexing failed: {result.stderr}")
    
    return "mondo"


@task
def publish_mondo(index_name: str, download_result: dict, color: str) -> str:
    """Publish indexed Mondo data."""
    version = download_result["version"]
    
    # Simulate publish operation
    publish_cmd = [
        "publish-mondo",
        "--index", index_name,
        "--version", version,
        "--color", color
    ]
    result = subprocess.run(publish_cmd, capture_output=True, text=True)
    if result.returncode != 0:
        raise RuntimeError(f"Publish failed: {result.stderr}")
    
    return f"Published Mondo index {index_name} (v{version})"


@task
def slack(message: str) -> None:
    """Send completion notification to Slack."""
    # In real implementation, would use Slack webhook or API
    print(f"[Slack Notification] {message}")


@flow
def etl_import_mondo(color: str = "prod"):
    """ETL pipeline for importing Mondo ontology data."""
    # Step 1: Validate parameters
    validated_color = params_validate(color)
    
    # Step 2: Download Mondo terms
    download_result = download_mondo_terms()
    
    # Step 3: Normalize terms
    normalized_path = normalized_mondo_terms(download_result, validated_color)
    
    # Step 4: Index to Elasticsearch
    index_name = index_mondo_terms(normalized_path, download_result, validated_color)
    
    # Step 5: Publish
    publish_result = publish_mondo(index_name, download_result, validated_color)
    
    # Step 6: Notify
    slack(publish_result)


if __name__ == "__main__":
    # For manual execution - scheduling would be configured via deployment
    etl_import_mondo()