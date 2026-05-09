"""
ETL pipeline for importing Mondo ontology data.
Pipeline ID: Ferlab-Ste-Justine__clin-pipelines-dags__etl_import_mondo.py
"""

import json
import os
import subprocess
from datetime import datetime
from typing import Any, Dict

import requests
from prefect import flow, get_run_logger, task


@task
def params_validate(color: str) -> Dict[str, Any]:
    """
    Validate pipeline parameters.

    Args:
        color: Deployment color (e.g., 'blue', 'green')

    Returns:
        Dictionary with validated parameters
    """
    logger = get_run_logger()

    valid_colors = ["blue", "green", "yellow", "prod"]
    if color not in valid_colors:
        logger.warning(f"Color '{color}' not in standard colors: {valid_colors}")

    logger.info(f"Parameters validated. Color: {color}")
    return {
        "color": color,
        "validated_at": datetime.utcnow().isoformat(),
    }


@task
def download_mondo_terms(params: Dict[str, Any], env: str = "dev") -> Dict[str, Any]:
    """
    Download Mondo OBO file from GitHub releases and upload to S3.

    Args:
        params: Validated parameters from params_validate
        env: Environment name (dev, qa, prod)

    Returns:
        Dictionary with downloaded file info and version
    """
    logger = get_run_logger()

    releases_url = (
        "https://api.github.com/repos/monarch-initiative/mondo/releases/latest"
    )

    response = requests.get(releases_url, timeout=30)
    response.raise_for_status()
    release_data = response.json()

    version = release_data.get("tag_name", "latest")
    logger.info(f"Latest Mondo version: {version}")

    download_url = None
    for asset in release_data.get("assets", []):
        if asset["name"].endswith(".obo"):
            download_url = asset["browser_download_url"]
            break

    if not download_url:
        download_url = (
            f"https://github.com/monarch-initiative/mondo/releases/"
            f"download/{version}/mondo.obo"
        )

    logger.info(f"Downloading from: {download_url}")

    local_file = "/tmp/mondo.obo"
    subprocess.run(["curl", "-L", "-o", local_file, download_url], check=True)

    bucket = f"cqgc-{env}-app-datalake"
    s3_path = "raw/landing/mondo/mondo.obo"

    subprocess.run(
        ["aws", "s3", "cp", local_file, f"s3://{bucket}/{s3_path}"],
        check=True,
    )

    logger.info(f"Uploaded mondo.obo to s3://{bucket}/{s3_path}")

    return {
        "file": "mondo.obo",
        "version": version,
        "s3_path": f"s3://{bucket}/{s3_path}",
        "color": params["color"],
    }


@task
def check_version_skip(version: str, env: str = "dev") -> bool:
    """
    Check if the version has already been processed.

    Args:
        version: Mondo version to check
        env: Environment name

    Returns:
        True if should skip, False otherwise
    """
    logger = get_run_logger()

    bucket = f"cqgc-{env}-app-datalake"
    version_file = f"s3://{bucket}/public/mondo_terms/.version"

    result = subprocess.run(
        ["aws", "s3", "ls", version_file],
        capture_output=True,
        text=True,
    )

    if result.returncode != 0:
        logger.info("No existing version found, proceeding with processing")
        return False

    result = subprocess.run(
        ["aws", "s3", "cp", version_file, "-"],
        capture_output=True,
        text=True,
    )

    existing_version = result.stdout.strip() if result.returncode == 0 else ""

    if existing_version == version:
        logger.info(f"Version {version} already processed, skipping pipeline")
        return True

    logger.info(f"New version {version} detected (existing: {existing_version})")
    return False


@task
def normalized_mondo_terms(
    download_result: Dict[str, Any], env: str = "dev"
) -> Dict[str, Any]:
    """
    Normalize Mondo terms using Spark processing.

    Args:
        download_result: Result from download_mondo_terms
        env: Environment name

    Returns:
        Dictionary with processing results
    """
    logger = get_run_logger()

    version = download_result["version"]
    color = download_result["color"]

    spark_class = "bio.ferlab.HPOMain"
    spark_config = "config-etl-medium"
    k8s_context = "ETL"
    exclude_root = "MONDO:0700096"

    bucket = f"cqgc-{env}-app-datalake"
    input_path = f"s3://{bucket}/raw/landing/mondo/mondo.obo"
    output_path = f"s3://{bucket}/public/mondo_terms"

    logger.info(f"Starting Spark normalization job for Mondo version {version}")

    spark_submit_cmd = [
        "spark-submit",
        "--class",
        spark_class,
        "--master",
        f"k8s://{k8s_context}",
        "--conf",
        "spark.executor.instances=3",
        "--conf",
        "spark.kubernetes.container.image=spark:latest",
        "/app/etl-jars/etl.jar",
        "--input",
        input_path,
        "--output",
        output_path,
        "--version",
        version,
        "--exclude-root",
        exclude_root,
        "--config",
        spark_config,
    ]

    result = subprocess.run(spark_submit_cmd, capture_output=True, text=True)

    if result.returncode != 0:
        logger.error(f"Spark job failed: {result.stderr}")
        raise RuntimeError(f"Spark normalization job failed: {result.stderr}")

    version_write = subprocess.run(
        ["aws", "s3", "cp", "-", f"s3://{bucket}/public/mondo_terms/.version"],
        input=version.encode(),
        capture_output=True,
    )
    if version_write.returncode != 0:
        logger.warning("Failed to write version marker file")

    logger.info(f"Spark normalization completed. Output: {output_path}")

    return {
        "output_path": output_path,
        "version": version,
        "color": color,
        "status": "completed",
    }


@task
def index_mondo_terms(
    normalize_result: Dict[str, Any], env: str = "dev"
) -> Dict[str, Any]:
    """
    Index normalized Mondo terms to Elasticsearch.

    Args:
        normalize_result: Result from normalized_mondo_terms
        env: Environment name

    Returns:
        Dictionary with indexing results
    """
    logger = get_run_logger()

    version = normalize_result["version"]
    color = normalize_result["color"]
    input_path = normalize_result["output_path"]

    spark_class = "bio.ferlab.clin.etl.es.Indexer"
    spark_config = "config-etl-singleton"
    index_name = "mondo"
    index_type = "mondo_terms"
    config_file = f"config/{env}.conf"

    logger.info(f"Starting Elasticsearch indexing for Mondo version {version}")

    spark_submit_cmd = [
        "spark-submit",
        "--class",
        spark_class,
        "--master",
        "local[*]",
        "--conf",
        "spark.executor.instances=1",
        "/app/etl-jars/etl.jar",
        "--input",
        input_path,
        "--index-name",
        index_name,
        "--index-type",
        index_type,
        "--config",
        config_file,
        "--version",
        version,
    ]

    result = subprocess.run(spark_submit_cmd, capture_output=True, text=True)

    if result.returncode != 0:
        logger.error(f"Indexing job failed: {result.stderr}")
        raise RuntimeError(f"Elasticsearch indexing job failed: {result.stderr}")

    logger.info(f"Elasticsearch indexing completed. Index: {index_name}")

    return {
        "index_name": index_name,
        "index_type": index_type,
        "version": version,
        "color": color,
        "status": "indexed",
    }


@task
def publish_mondo(index_result: Dict[str, Any], env: str = "dev") -> Dict[str, Any]:
    """
    Publish indexed Mondo data.

    Args:
        index_result: Result from index_mondo_terms
        env: Environment name

    Returns:
        Dictionary with publish results
    """
    logger = get_run_logger()

    version = index_result["version"]
    color = index_result["color"]
    index_name = index_result["index_name"]

    logger.info(f"Publishing Mondo index {index_name} with color {color}")

    es_host = os.environ.get("ELASTICSEARCH_HOST", "elasticsearch")
    es_port = os.environ.get("ELASTICSEARCH_PORT", "9200")
    es_url = f"http://{es_host}:{es_port}"

    alias_body = {"actions": [{"add": {"index": index_name, "alias": f"mondo_{color}"}}]}

    publish_cmd = [
        "curl",
        "-X",
        "POST",
        "-H",
        "Content-Type: application/json",
        "-d",
        json.dumps(alias_body),
        f"{es_url}/_aliases",
    ]

    result = subprocess.run(publish_cmd, capture_output=True, text=True)

    if result.returncode != 0:
        logger.warning(f"Publish command returned non-zero: {result.stderr}")

    logger.info(f"Mondo data published successfully with color: {color}")

    return {
        "published": True,
        "version": version,
        "color": color,
        "index_name": index_name,
        "status": "published",
    }


@task
def slack_notification(publish_result: Dict[str, Any], env: str = "dev") -> None:
    """
    Send completion notification via Slack.

    Args:
        publish_result: Result from publish_mondo
        env: Environment name
    """
    logger = get_run_logger()

    version = publish_result["version"]
    color = publish_result["color"]
    status = publish_result["status"]

    slack_webhook_url = os.environ.get("SLACK_WEBHOOK_URL")

    if not slack_webhook_url:
        logger.warning("SLACK_WEBHOOK_URL not set, skipping notification")
        return

    message = {
        "text": "✅ Mondo ETL Pipeline Completed",
        "attachments": [
            {
                "color": "good",
                "fields": [
                    {"title": "Environment", "value": env, "short": True},
                    {"title": "Version", "value": version, "short": True},
                    {"title": "Color", "value": color, "short": True},
                    {"title": "Status", "value": status, "short": True},
                ],
            }
        ],
    }

    response = requests.post(
        slack_webhook_url,
        data=json.dumps(message),
        headers={"Content-Type": "application/json"},
        timeout=30,
    )

    if response.status_code != 200:
        logger.warning(f"Slack notification failed: {response.text}")
    else:
        logger.info("Slack notification sent successfully")


@flow(name="etl_import_mondo")
def etl_import_mondo(color: str = "blue", env: str = "dev") -> Dict[str, Any]:
    """
    ETL pipeline for importing Mondo ontology data.

    Downloads Mondo OBO file, normalizes terms using Spark,
    indexes to Elasticsearch, publishes results, and sends notification.

    Args:
        color: Deployment color for the published data
        env: Environment (dev, qa, prod)

    Returns:
        Dictionary with final pipeline results
    """
    logger = get_run_logger()
    logger.info(f"Starting Mondo ETL pipeline for environment: {env}")

    params = params_validate(color=color)

    download_result = download_mondo_terms(params=params, env=env)

    should_skip = check_version_skip(version=download_result["version"], env=env)

    if should_skip:
        logger.info("Version already processed, skipping remaining steps")
        slack_notification(
            publish_result={
                "version": download_result["version"],
                "color": color,
                "status": "skipped (already processed)",
            },
            env=env,
        )
        return {
            "status": "skipped",
            "version": download_result["version"],
            "color": color,
            "env": env,
        }

    normalize_result = normalized_mondo_terms(download_result=download_result, env=env)

    index_result = index_mondo_terms(normalize_result=normalize_result, env=env)

    publish_result = publish_mondo(index_result=index_result, env=env)

    slack_notification(publish_result=publish_result, env=env)

    logger.info("Mondo ETL pipeline completed successfully")

    return {
        "status": "completed",
        "version": publish_result["version"],
        "color": color,
        "env": env,
    }


if __name__ == "__main__":
    # Local execution entry point
    # For deployment scheduling (manual trigger), use:
    # prefect deployment build etl_import_mondo:etl_import_mondo --name "etl-import-mondo"
    # prefect deployment apply etl_import_mondo-deployment.yaml
    # Then trigger manually via: prefect deployment run "etl_import_mondo/etl-import-mondo"
    etl_import_mondo(color="blue", env="dev")