from prefect import flow, task
import requests
import os
import time
import json
from typing import Optional, Dict, Any


@task
def params_validate(color: str) -> Dict[str, Any]:
    if not color:
        raise ValueError("Parameter 'color' is required")
    return {"color": color}


@task
def download_mondo_terms() -> Dict[str, Any]:
    # Simulate downloading from GitHub releases
    url = "https://github.com/monarch-initiative/mondo/releases/latest/download/mondo-base.obo"
    response = requests.get(url)
    response.raise_for_status()

    # Save to local file
    filename = "mondo.obo"
    with open(filename, "wb") as f:
        f.write(response.content)

    # Extract version from response headers or filename if available
    version = "latest"  # In real use, parse from GitHub API or file content

    # Simulate upload to S3 bucket (skip actual upload for this example)
    # In production, use boto3 to upload to cqgc-{env}-app-datalake/raw/landing/mondo

    return {
        "filename": filename,
        "version": version
    }


@task
def normalized_mondo_terms(
    mondo_file: str,
    version: str,
    color: str
) -> Dict[str, Any]:
    # Simulate Spark job execution
    # In real use, submit to Kubernetes with Spark operator or similar
    # Using provided class: bio.ferlab.HPOMain
    # Config: config-etl-medium, k8s_context=ETL, exclude_root=MONDO:0700096

    # Simulate processing
    output_path = f"cqgc-{color}-app-datalake/public/mondo_terms"
    os.makedirs(output_path, exist_ok=True)
    with open(os.path.join(output_path, "mondo_terms.json"), "w") as f:
        json.dump({"version": version, "status": "normalized"}, f)

    return {
        "output_path": output_path,
        "version": version
    }


@task
def index_mondo_terms(
    normalized_path: str,
    version: str,
    color: str
) -> Dict[str, Any]:
    # Simulate Elasticsearch indexing via Spark job
    # Class: bio.ferlab.clin.etl.es.Indexer
    # Config: config-etl-singleton, index_name=mondo, index_type=mondo_terms

    # Simulate reading template and indexing
    template_path = "mondo_terms_template.json"
    if not os.path.exists(template_path):
        with open(template_path, "w") as f:
            json.dump({"template": "mondo_terms", "version": 1}, f)

    # Simulate indexing
    index_name = f"mondo-{version}"
    return {
        "index_name": index_name,
        "version": version
    }


@task
def publish_mondo(
    index_name: str,
    version: str,
    color: str
) -> Dict[str, Any]:
    # Simulate publishing step (e.g., alias switch in Elasticsearch)
    published_alias = "mondo"
    return {
        "published_alias": published_alias,
        "version": version
    }


@task
def slack(
    color: str,
    version: str,
    published_alias: str
) -> None:
    # Simulate sending Slack notification
    message = f"Mondo ETL pipeline completed for color={color}, version={version}, published to alias={published_alias}"
    print(f"[Slack Notification] {message}")
    # In real use, use slack_sdk or webhook


@flow(name="etl_import_mondo")
def etl_import_mondo(color: str = "prod"):
    # Step 1: Validate parameters
    validated_params = params_validate(color)

    # Step 2: Download Mondo terms
    download_result = download_mondo_terms()

    # Step 3: Normalize terms
    normalize_result = normalized_mondo_terms(
        mondo_file=download_result["filename"],
        version=download_result["version"],
        color=validated_params["color"]
    )

    # Step 4: Index to Elasticsearch
    index_result = index_mondo_terms(
        normalized_path=normalize_result["output_path"],
        version=normalize_result["version"],
        color=validated_params["color"]
    )

    # Step 5: Publish
    publish_result = publish_mondo(
        index_name=index_result["index_name"],
        version=index_result["version"],
        color=validated_params["color"]
    )

    # Step 6: Notify
    slack(
        color=validated_params["color"],
        version=publish_result["version"],
        published_alias=publish_result["published_alias"]
    )


if __name__ == "__main__":
    # For manual execution
    etl_import_mondo(color="prod")

# Note: For scheduling, deploy this flow with a CronSchedule or IntervalSchedule
# via `prefect deployment build ...` and `prefect deployment apply ...`
# as the pipeline is manually triggered per description.