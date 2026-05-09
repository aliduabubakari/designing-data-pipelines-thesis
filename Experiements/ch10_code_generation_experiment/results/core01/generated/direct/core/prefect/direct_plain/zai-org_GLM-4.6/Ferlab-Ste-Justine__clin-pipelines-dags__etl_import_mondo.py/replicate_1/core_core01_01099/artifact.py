import os
import json
import subprocess
from typing import Dict, Any, Optional
from prefect import flow, task
import requests


@task
def params_validate(color: str) -> Dict[str, Any]:
    """Validate pipeline parameters."""
    if not color:
        raise ValueError("Color parameter is required")
    return {"color": color, "env": os.getenv("ENV", "dev")}


@task
def download_mondo_terms() -> Dict[str, Any]:
    """Download Mondo OBO file from GitHub releases and upload to S3."""
    # Get latest release from GitHub API
    api_url = "https://api.github.com/repos/monarch-initiative/mondo/releases/latest"
    response = requests.get(api_url)
    response.raise_for_status()
    release_data = response.json()
    
    # Find the OBO file in assets
    obo_asset = None
    for asset in release_data.get("assets", []):
        if asset["name"].endswith(".obo"):
            obo_asset = asset
            break
    
    if not obo_asset:
        raise ValueError("No OBO file found in latest release")
    
    # Download the file
    download_url = obo_asset["browser_download_url"]
    file_response = requests.get(download_url)
    file_response.raise_for_status()
    
    # Save locally (in real implementation, would upload to S3)
    local_path = "mondo.obo"
    with open(local_path, "wb") as f:
        f.write(file_response.content)
    
    return {
        "file_path": local_path,
        "version": release_data["tag_name"],
        "download_url": download_url
    }


@task
def normalized_mondo_terms(
    mondo_file: Dict[str, Any],
    env: str,
    color: str
) -> Dict[str, Any]:
    """Normalize Mondo terms using Spark processing."""
    # In real implementation, this would submit a Spark job
    # For now, simulate the container run
    cmd = [
        "docker", "run", "--rm",
        "-v", f"{os.getcwd()}:/data",
        "spark-pyspark:latest",
        "spark-submit",
        "--class", "bio.ferlab.HPOMain",
        "--master", "k8s://https://kubernetes.default.svc",
        "--conf", "spark.kubernetes.context=ETL",
        "--conf", "spark.kubernetes.namespace=etl",
        "--conf", "spark.kubernetes.container.image=spark-pyspark:latest",
        "/data/normalize_mondo.py",
        "--input", mondo_file["file_path"],
        "--output", f"/data/processed/mondo_terms_{color}",
        "--exclude-root", "MONDO:0700096"
    ]
    
    # Simulate execution
    result = subprocess.run(cmd, capture_output=True, text=True)
    if result.returncode != 0:
        raise RuntimeError(f"Spark job failed: {result.stderr}")
    
    return {
        "processed_data_path": f"cqgc-{env}-app-datalake/public/mondo_terms",
        "version": mondo_file["version"]
    }


@task
def index_mondo_terms(
    processed_data: Dict[str, Any],
    env: str,
    color: str
) -> Dict[str, Any]:
    """Index normalized Mondo terms to Elasticsearch."""
    # Load Elasticsearch template
    template_path = "mondo_terms_template.json"
    if not os.path.exists(template_path):
        # Create default template if not exists
        default_template = {
            "index_patterns": ["mondo*"],
            "settings": {"number_of_shards": 1},
            "mappings": {
                "properties": {
                    "id": {"type": "keyword"},
                    "name": {"type": "text"},
                    "definition": {"type": "text"}
                }
            }
        }
        with open(template_path, "w") as f:
            json.dump(default_template, f)
    
    # Simulate Spark job for indexing
    cmd = [
        "docker", "run", "--rm",
        "-v", f"{os.getcwd()}:/data",
        "spark-pyspark:latest",
        "spark-submit",
        "--class", "bio.ferlab.clin.etl.es.Indexer",
        "--master", "k8s://https://kubernetes.default.svc",
        "--conf", "spark.kubernetes.context=ETL",
        "--conf", "spark.kubernetes.namespace=etl",
        "--conf", "spark.kubernetes.container.image=spark-pyspark:latest",
        "/data/index_mondo.py",
        "--input", processed_data["processed_data_path"],
        "--index-name", "mondo",
        "--index-type", "mondo_terms",
        "--config-file", f"config/{env}.conf",
        "--template", "/data/mondo_terms_template.json"
    ]
    
    # Simulate execution
    result = subprocess.run(cmd, capture_output=True, text=True)
    if result.returncode != 0:
        raise RuntimeError(f"Spark indexing job failed: {result.stderr}")
    
    return {
        "index_name": "mondo",
        "version": processed_data["version"]
    }


@task
def publish_mondo(
    index_data: Dict[str, Any],
    color: str
) -> Dict[str, Any]:
    """Publish indexed Mondo data."""
    # Simulate Spark job for publishing
    cmd = [
        "docker", "run", "--rm",
        "-v", f"{os.getcwd()}:/data",
        "spark-pyspark:latest",
        "spark-submit",
        "--master", "k8s://https://kubernetes.default.svc",
        "/data/publish_mondo.py",
        "--index", index_data["index_name"],
        "--color", color,
        "--version", index_data["version"]
    ]
    
    # Simulate execution
    result = subprocess.run(cmd, capture_output=True, text=True)
    if result.returncode != 0:
        raise RuntimeError(f"Spark publishing job failed: {result.stderr}")
    
    return {
        "published_index": index_data["index_name"],
        "version": index_data["version"],
        "color": color
    }


@task
def slack_notification(publish_result: Dict[str, Any]) -> None:
    """Send completion notification to Slack."""
    webhook_url = os.getenv("SLACK_WEBHOOK_URL")
    if not webhook_url:
        print("Slack webhook URL not configured, skipping notification")
        return
    
    message = {
        "text": f"Mondo ETL pipeline completed successfully!",
        "attachments": [{
            "color": "good",
            "fields": [
                {"title": "Index", "value": publish_result["published_index"], "short": True},
                {"title": "Version", "value": publish_result["version"], "short": True},
                {"title": "Color", "value": publish_result["color"], "short": True}
            ]
        }]
    }
    
    response = requests.post(webhook_url, json=message)
    response.raise_for_status()


@flow(name="etl_import_mondo")
def etl_import_mondo(color: str = "blue") -> None:
    """ETL pipeline for importing Mondo ontology data."""
    # Validate parameters
    params = params_validate(color)
    
    # Download Mondo terms
    mondo_data = download_mondo_terms()
    
    # Normalize terms using Spark
    normalized_data = normalized_mondo_terms.submit(
        mondo_file=mondo_data,
        env=params["env"],
        color=params["color"]
    )
    
    # Index to Elasticsearch
    index_data = index_mondo_terms.submit(
        processed_data=normalized_data,
        env=params["env"],
        color=params["color"]
    )
    
    # Publish results
    publish_result = publish_mondo.submit(
        index_data=index_data,
        color=params["color"]
    )
    
    # Send notification
    slack_notification.submit(publish_result)


if __name__ == "__main__":
    # For manual execution
    etl_import_mondo(color="blue")
    # Note: For scheduled execution, configure deployment with appropriate schedule