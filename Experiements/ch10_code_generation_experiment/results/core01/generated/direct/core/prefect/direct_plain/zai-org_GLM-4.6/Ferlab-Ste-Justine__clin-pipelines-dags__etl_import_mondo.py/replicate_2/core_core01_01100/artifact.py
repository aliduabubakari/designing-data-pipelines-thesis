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
    return {"color": color, "validated": True}


@task
def download_mondo_terms() -> Dict[str, Any]:
    """Download Mondo OBO file from GitHub releases."""
    # Get latest release from GitHub API
    api_url = "https://api.github.com/repos/monarch-initiative/mondo/releases/latest"
    response = requests.get(api_url)
    response.raise_for_status()
    release_data = response.json()
    
    # Find the OBO file in release assets
    obo_url = None
    version = release_data["tag_name"]
    for asset in release_data["assets"]:
        if asset["name"].endswith(".obo"):
            obo_url = asset["browser_download_url"]
            break
    
    if not obo_url:
        raise ValueError("No OBO file found in latest release")
    
    # Download the file
    response = requests.get(obo_url)
    response.raise_for_status()
    
    # Save to local file
    filename = "mondo.obo"
    with open(filename, "wb") as f:
        f.write(response.content)
    
    return {
        "file": filename,
        "version": version,
        "downloaded": True
    }


@task
def normalized_mondo_terms(
    mondo_data: Dict[str, Any],
    spark_class: str = "bio.ferlab.HPOMain",
    spark_config: str = "config-etl-medium",
    k8s_context: str = "ETL",
    exclude_root: str = "MONDO:0700096"
) -> Dict[str, Any]:
    """Normalize Mondo terms using Spark processing."""
    # Simulate Spark job execution with container
    cmd = [
        "docker", "run", "--rm",
        "-v", f"{os.getcwd()}:/data",
        "spark:latest",
        "spark-submit",
        "--class", spark_class,
        "--master", "k8s://" + k8s_context,
        "--conf", f"spark.config={spark_config}",
        "--conf", f"exclude.root={exclude_root}",
        "/data/" + mondo_data["file"]
    ]
    
    result = subprocess.run(cmd, capture_output=True, text=True)
    if result.returncode != 0:
        raise RuntimeError(f"Spark job failed: {result.stderr}")
    
    return {
        "processed_data": "public/mondo_terms",
        "version": mondo_data["version"],
        "normalized": True
    }


@task
def index_mondo_terms(
    normalized_data: Dict[str, Any],
    spark_class: str = "bio.ferlab.clin.etl.es.Indexer",
    spark_config: str = "config-etl-singleton",
    index_name: str = "mondo",
    index_type: str = "mondo_terms",
    config_file: str = "config/dev.conf"
) -> Dict[str, Any]:
    """Index normalized Mondo terms to Elasticsearch."""
    # Create Elasticsearch index template
    template = {
        "index_patterns": [f"{index_name}-*"],
        "template": {
            "settings": {"number_of_shards": 1},
            "mappings": {
                "properties": {
                    "id": {"type": "keyword"},
                    "name": {"type": "text"},
                    "definition": {"type": "text"},
                    "synonyms": {"type": "keyword"}
                }
            }
        }
    }
    
    with open("mondo_terms_template.json", "w") as f:
        json.dump(template, f)
    
    # Simulate Spark indexing job
    cmd = [
        "docker", "run", "--rm",
        "-v", f"{os.getcwd()}:/data",
        "spark:latest",
        "spark-submit",
        "--class", spark_class,
        "--master", "local[*]",
        "--conf", f"spark.config={spark_config}",
        "--conf", f"index.name={index_name}",
        "--conf", f"index.type={index_type}",
        "--conf", f"config.file={config_file}",
        "/data/mondo_terms_template.json"
    ]
    
    result = subprocess.run(cmd, capture_output=True, text=True)
    if result.returncode != 0:
        raise RuntimeError(f"Indexing job failed: {result.stderr}")
    
    return {
        "index": index_name,
        "version": normalized_data["version"],
        "indexed": True
    }


@task
def publish_mondo(
    indexed_data: Dict[str, Any],
    color: str
) -> Dict[str, Any]:
    """Publish indexed Mondo data."""
    # Simulate publishing process
    cmd = [
        "docker", "run", "--rm",
        "-v", f"{os.getcwd()}:/data",
        "spark:latest",
        "spark-submit",
        "--class", "bio.ferlab.Publisher",
        "--master", "local[*]",
        "--conf", f"color={color}",
        "--conf", f"index={indexed_data['index']}",
        "--conf", f"version={indexed_data['version']}"
    ]
    
    result = subprocess.run(cmd, capture_output=True, text=True)
    if result.returncode != 0:
        raise RuntimeError(f"Publishing job failed: {result.stderr}")
    
    return {
        "published_data": f"Published Mondo index {indexed_data['index']}",
        "version": indexed_data["version"],
        "published": True
    }


@task
def slack_notification(publish_result: Dict[str, Any]) -> None:
    """Send completion notification to Slack."""
    message = (
        f"Mondo ETL pipeline completed successfully!\n"
        f"Version: {publish_result['version']}\n"
        f"Published: {publish_result['published_data']}"
    )
    
    # Simulate Slack notification (in real implementation, use Slack API)
    print(f"SLACK NOTIFICATION: {message}")
    
    # Uncomment below for actual Slack integration
    # webhook_url = os.getenv("SLACK_WEBHOOK_URL")
    # if webhook_url:
    #     response = requests.post(webhook_url, json={"text": message})
    #     response.raise_for_status()


@flow(name="etl_import_mondo")
def etl_import_mondo(color: str = "blue") -> None:
    """ETL pipeline for importing Mondo ontology data."""
    # Validate parameters
    validated_params = params_validate.submit(color)
    
    # Download Mondo terms
    mondo_data = download_mondo_terms.submit(wait_for=[validated_params])
    
    # Normalize terms using Spark
    normalized_data = normalized_mondo_terms.submit(mondo_data)
    
    # Index to Elasticsearch
    indexed_data = index_mondo_terms.submit(normalized_data)
    
    # Publish results
    publish_result = publish_mondo.submit(indexed_data, color)
    
    # Send notification
    slack_notification.submit(publish_result)


if __name__ == "__main__":
    # For manual execution - deployment scheduling would be configured separately
    etl_import_mondo()