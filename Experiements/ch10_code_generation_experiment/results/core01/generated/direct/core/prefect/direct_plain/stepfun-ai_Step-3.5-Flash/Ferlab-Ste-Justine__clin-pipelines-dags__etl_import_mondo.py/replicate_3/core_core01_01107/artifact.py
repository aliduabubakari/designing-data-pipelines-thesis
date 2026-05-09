import os
import json
import subprocess
import requests
import boto3
from botocore.exceptions import ClientError
from prefect import flow, task

# Environment variables expected:
# ENV: environment (dev, prod, etc.)
# AWS_ACCESS_KEY_ID, AWS_SECRET_ACCESS_KEY, AWS_DEFAULT_REGION: for S3
# SLACK_WEBHOOK_URL: for Slack notifications
# GITHUB_TOKEN: for GitHub API access (optional but recommended)


@task
def params_validate(color: str) -> str:
    """Validate pipeline parameters."""
    # Basic validation: ensure color is non-empty string
    if not color or not isinstance(color, str):
        raise ValueError("Invalid color parameter")
    return color


@task
def download_mondo_terms() -> tuple:
    """
    Download Mondo OBO file from GitHub releases and upload to S3.
    Returns: (local_file_path, version)
    """
    env = os.getenv("ENV")
    if not env:
        raise ValueError("ENV environment variable must be set")

    # Get latest release from GitHub
    release_url = "https://api.github.com/repos/monarch-initiative/mondo/releases/latest"
    headers = {}
    github_token = os.getenv("GITHUB_TOKEN")
    if github_token:
        headers["Authorization"] = f"token {github_token}"

    response = requests.get(release_url, headers=headers)
    response.raise_for_status()
    release = response.json()
    version = release.get("tag_name", "unknown")

    # Find OBO asset
    assets = release.get("assets", [])
    obo_asset = None
    for asset in assets:
        if asset.get("name", "").endswith(".obo"):
            obo_asset = asset
            break

    if not obo_asset:
        raise ValueError("No OBO file found in release assets")

    # Download OBO file
    download_url = obo_asset["browser_download_url"]
    local_filename = f"mondo_{version}.obo"
    response = requests.get(download_url, stream=True, headers=headers)
    response.raise_for_status()

    with open(local_filename, "wb") as f:
        for chunk in response.iter_content(chunk_size=8192):
            f.write(chunk)

    # Upload to S3
    s3 = boto3.client(
        "s3",
        aws_access_key_id=os.getenv("AWS_ACCESS_KEY_ID"),
        aws_secret_access_key=os.getenv("AWS_SECRET_ACCESS_KEY"),
        region_name=os.getenv("AWS_DEFAULT_REGION", "us-east-1"),
    )

    bucket = f"cqgc-{env}-app-datalake"
    s3_key = f"raw/landing/mondo/mondo.obo"
    s3.upload_file(local_filename, bucket, s3_key)

    return local_filename, version


@task
def normalized_mondo_terms(download_result: tuple) -> tuple:
    """
    Normalize Mondo terms using Spark processing.
    Returns: (processed_s3_path, version)
    """
    env = os.getenv("ENV")
    if not env:
        raise ValueError("ENV environment variable must be set")

    local_file, version = download_result

    # Spark job parameters
    spark_class = "bio.ferlab.HPOMain"
    spark_config = "config-etl-medium"
    k8s_context = "ETL"
    exclude_root = "MONDO:0700096"

    # Set Kubernetes context
    subprocess.run(["kubectl", "config", "use-context", k8s_context], check=True)

    # Construct spark-submit command
    # Note: This assumes spark-submit is available in PATH and appropriate jars/scripts exist
    output_path = f"s3://cqgc-{env}-app-datalake/public/mondo_terms"
    command = [
        "spark-submit",
        "--class", spark_class,
        "--conf", f"spark.config={spark_config}",
        "--exclude-root", exclude_root,
        # Add path to jar/script that contains the main class
        "/path/to/mondo-processing.jar",
        local_file,
        output_path,
        version
    ]

    result = subprocess.run(command, capture_output=True, text=True)
    if result.returncode != 0:
        raise RuntimeError(f"Spark job failed: {result.stderr}")

    return output_path, version


@task
def index_mondo_terms(normalized_result: tuple) -> tuple:
    """
    Index normalized Mondo terms to Elasticsearch.
    Returns: (index_name, version)
    """
    env = os.getenv("ENV")
    if not env:
        raise ValueError("ENV environment variable must be set")

    processed_path, version = normalized_result

    # Spark job parameters
    spark_class = "bio.ferlab.clin.etl.es.Indexer"
    spark_config = "config-etl-singleton"
    index_name = "mondo"
    index_type = "mondo_terms"
    config_file = f"config/{env}.conf"

    # Assume template file exists in working directory
    template_path = "mondo_terms_template.json"
    if not os.path.exists(template_path):
        raise FileNotFoundError(f"Template file not found: {template_path}")

    command = [
        "spark-submit",
        "--class", spark_class,
        "--conf", f"spark.config={spark_config}",
        "--index-name", index_name,
        "--index-type", index_type,
        "--config-file", config_file,
        "/path/to/es-indexer.jar",
        "--input", processed_path,
        "--version", version,
        "--template", template_path
    ]

    result = subprocess.run(command, capture_output=True, text=True)
    if result.returncode != 0:
        raise RuntimeError(f"Indexing job failed: {result.stderr}")

    return index_name, version


@task
def publish_mondo(index_result: tuple, color: str) -> str:
    """
    Publish indexed Mondo data.
    Returns: published_status
    """
    index_name, version = index_result

    # Spark job for publishing - assuming Publisher class exists
    spark_class = "bio.ferlab.clin.etl.es.Publisher"

    command = [
        "spark-submit",
        "--class", spark_class,
        "--color", color,
        "--version", version,
        "--index", index_name,
        "/path/to/publisher.jar"
    ]

    result = subprocess.run(command, capture_output=True, text=True)
    if result.returncode != 0:
        raise RuntimeError(f"Publish job failed: {result.stderr}")

    return f"Published {index_name} version {version} with color {color}"


@task
def slack(publish_result: str, version: str, color: str):
    """Send completion notification to Slack."""
    webhook_url = os.getenv("SLACK_WEBHOOK_URL")
    if not webhook_url:
        raise ValueError("SLACK_WEBHOOK_URL environment variable must be set")

    message = {
        "text": f"ETL Import Mondo completed\n"
                f"Version: {version}\n"
                f"Color: {color}\n"
                f"Status: {publish_result}"
    }

    response = requests.post(webhook_url, json=message)
    response.raise_for_status()


@flow(name="etl_import_mondo")
def etl_import_mondo(color: str):
    """
    ETL pipeline for importing Mondo ontology data.
    Schedule: manual execution
    """
    # Validate parameters
    validated_color = params_validate(color)

    # Download Mondo terms from GitHub releases
    download_result = download_mondo_terms()

    # Normalize terms using Spark
    normalized_result = normalized_mondo_terms(download_result)

    # Index to Elasticsearch
    index_result = index_mondo_terms(normalized_result)

    # Publish indexed data
    publish_result = publish_mondo(index_result, validated_color)

    # Send notification
    slack(publish_result, index_result[1], validated_color)


if __name__ == "__main__":
    # For local execution, provide a default color or get from environment
    flow_color = os.getenv("PIPELINE_COLOR", "green")
    etl_import_mondo(flow_color)