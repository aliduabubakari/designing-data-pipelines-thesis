from prefect import flow, task
import requests
import subprocess
import os
import time
from typing import Optional


@task
def params_validate(color: str) -> str:
    if not color:
        raise ValueError("Parameter 'color' is required")
    return color


@task
def download_mondo_terms() -> dict:
    # Simulate downloading mondo.obo and extracting version
    url = "https://github.com/monarch-initiative/mondo/releases/latest/download/mondo.obo"
    response = requests.get(url)
    response.raise_for_status()
    
    # Save file locally (in real use, would upload to S3)
    with open("mondo.obo", "wb") as f:
        f.write(response.content)
    
    # Extract version from file (simplified)
    version = "unknown"
    with open("mondo.obo", "r") as f:
        for line in f:
            if line.startswith("data-version:"):
                version = line.split(":", 1)[1].strip()
                break
    
    return {"file_path": "mondo.obo", "version": version}


@task
def normalized_mondo_terms(mondo_data: dict, color: str) -> str:
    # Simulate Spark job for normalization
    # In real use, this would submit a Spark job to Kubernetes
    input_path = mondo_data["file_path"]
    version = mondo_data["version"]
    exclude_root = "MONDO:0700096"
    
    # Simulate processing
    output_path = f"cqgc-{color}-app-datalake/public/mondo_terms"
    os.makedirs(output_path, exist_ok=True)
    with open(f"{output_path}/normalized_terms.json", "w") as f:
        f.write(f"{{\"version\": \"{version}\", \"exclude_root\": \"{exclude_root}\"}}")
    
    return output_path


@task
def index_mondo_terms(normalized_path: str, mondo_data: dict, color: str) -> str:
    # Simulate indexing to Elasticsearch via Spark
    version = mondo_data["version"]
    index_name = "mondo"
    
    # Simulate index creation
    index_id = f"{index_name}_{version}"
    print(f"Indexing {normalized_path} to Elasticsearch index {index_id}")
    
    return index_id


@task
def publish_mondo(index_id: str, color: str) -> str:
    # Simulate publishing step
    published_location = f"Published Mondo index {index_id} for environment {color}"
    print(published_location)
    return published_location


@task
def slack(message: str) -> None:
    # Simulate sending Slack notification
    print(f"[Slack Notification] {message}")


@flow
def etl_import_mondo(color: str = "prod"):
    # Step 1: Validate parameters
    validated_color = params_validate(color)
    
    # Step 2: Download Mondo terms
    mondo_data = download_mondo_terms()
    
    # Step 3: Normalize terms
    normalized_path = normalized_mondo_terms(mondo_data, validated_color)
    
    # Step 4: Index to Elasticsearch
    index_id = index_mondo_terms(normalized_path, mondo_data, validated_color)
    
    # Step 5: Publish
    published = publish_mondo(index_id, validated_color)
    
    # Step 6: Notify
    slack(published)


if __name__ == "__main__":
    # For manual execution; scheduling would be configured via Prefect deployment
    etl_import_mondo()