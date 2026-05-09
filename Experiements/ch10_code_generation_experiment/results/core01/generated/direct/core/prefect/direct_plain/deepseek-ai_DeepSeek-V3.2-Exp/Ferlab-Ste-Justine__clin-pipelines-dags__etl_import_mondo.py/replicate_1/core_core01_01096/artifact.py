import json
import os
import subprocess
import time
from datetime import datetime
from typing import Dict, Optional

import requests
from prefect import flow, task
from prefect.context import get_run_context
from prefect.logging import get_run_logger


@task(name="params_validate")
def params_validate(color: str) -> Dict[str, str]:
    """
    Validate pipeline parameters.
    """
    logger = get_run_logger()
    logger.info(f"Validating parameters: color={color}")
    
    if not color:
        raise ValueError("Parameter 'color' is required")
    
    valid_colors = ["blue", "green"]
    if color not in valid_colors:
        raise ValueError(f"Invalid color '{color}'. Must be one of {valid_colors}")
    
    return {"color": color, "env": os.getenv("ENV", "dev")}


@task(name="download_mondo_terms")
def download_mondo_terms(params: Dict[str, str]) -> Dict[str, str]:
    """
    Download Mondo OBO file from GitHub releases and upload to S3.
    """
    logger = get_run_logger()
    env = params["env"]
    
    # Get latest release from GitHub
    logger.info("Fetching latest Mondo release from GitHub")
    releases_url = "https://api.github.com/repos/monarch-initiative/mondo/releases/latest"
    response = requests.get(releases_url)
    response.raise_for_status()
    release_data = response.json()
    
    # Find OBO asset
    obo_asset = None
    for asset in release_data.get("assets", []):
        if asset["name"] == "mondo.obo":
            obo_asset = asset
            break
    
    if not obo_asset:
        raise ValueError("mondo.obo file not found in latest release")
    
    # Download OBO file
    download_url = obo_asset["browser_download_url"]
    logger.info(f"Downloading Mondo OBO file from {download_url}")
    obo_response = requests.get(download_url)
    obo_response.raise_for_status()
    
    obo_content = obo_response.content
    version = release_data["tag_name"]
    
    # Upload to S3
    bucket = f"cqgc-{env}-app-datalake"
    s3_key = f"raw/landing/mondo/mondo_{version}.obo"
    
    logger.info(f"Uploading to S3: s3://{bucket}/{s3_key}")
    
    # Using AWS CLI for S3 upload (assuming AWS credentials are configured)
    subprocess.run([
        "aws", "s3", "cp", "-",
        f"s3://{bucket}/{s3_key}"
    ], input=obo_content, check=True)
    
    return {
        "version": version,
        "s3_path": f"s3://{bucket}/{s3_key}",
        "download_url": download_url
    }


@task(name="normalized_mondo_terms")
def normalized_mondo_terms(params: Dict[str, str], download_result: Dict[str, str]) -> Dict[str, str]:
    """
    Normalize Mondo terms using Spark processing.
    """
    logger = get_run_logger()
    env = params["env"]
    version = download_result["version"]
    s3_path = download_result["s3_path"]
    
    logger.info(f"Starting Spark normalization for Mondo version {version}")
    
    # Run Spark job using kubectl (assuming Kubernetes context is configured)
    spark_command = [
        "kubectl", "--context=ETL", "exec", "-it", "spark-client", "--",
        "spark-submit",
        "--master", "k8s://https://kubernetes.default.svc",
        "--deploy-mode", "cluster",
        "--name", "mondo-normalization",
        "--class", "bio.ferlab.HPOMain",
        "--conf", "spark.kubernetes.namespace=etl",
        "--conf", "spark.executor.instances=3",
        "--conf", "spark.executor.memory=4G",
        "--conf", "spark.driver.memory=2G",
        "--conf", f"spark.kubernetes.container.image=ferlabcr/mondo-normalizer:{env}",
        "local:///opt/spark/work-dir/mondo-normalizer.jar",
        "--input", s3_path,
        "--output", f"s3://cqgc-{env}-app-datalake/public/mondo_terms/{version}",
        "--exclude-root", "MONDO:0700096",
        "--env", env
    ]
    
    logger.info(f"Executing Spark command: {' '.join(spark_command)}")
    
    try:
        result = subprocess.run(spark_command, capture_output=True, text=True, check=True)
        logger.info(f"Spark normalization completed: {result.stdout}")
    except subprocess.CalledProcessError as e:
        logger.error(f"Spark normalization failed: {e.stderr}")
        raise
    
    return {
        "processed_path": f"s3://cqgc-{env}-app-datalake/public/mondo_terms/{version}",
        "version": version
    }


@task(name="index_mondo_terms")
def index_mondo_terms(params: Dict[str, str], normalization_result: Dict[str, str]) -> Dict[str, str]:
    """
    Index normalized Mondo terms to Elasticsearch.
    """
    logger = get_run_logger()
    env = params["env"]
    version = normalization_result["version"]
    processed_path = normalization_result["processed_path"]
    
    logger.info(f"Indexing Mondo terms version {version} to Elasticsearch")
    
    # Load Elasticsearch template
    template_path = "mondo_terms_template.json"
    with open(template_path, "r") as f:
        template_content = json.load(f)
    
    # Run Spark indexing job
    spark_command = [
        "kubectl", "--context=ETL", "exec", "-it", "spark-client", "--",
        "spark-submit",
        "--master", "k8s://https://kubernetes.default.svc",
        "--deploy-mode", "cluster",
        "--name", "mondo-indexing",
        "--class", "bio.ferlab.clin.etl.es.Indexer",
        "--conf", "spark.kubernetes.namespace=etl",
        "--conf", "spark.executor.instances=1",
        "--conf", "spark.executor.memory=8G",
        "--conf", "spark.driver.memory=4G",
        "--conf", f"spark.kubernetes.container.image=ferlabcr/mondo-indexer:{env}",
        "local:///opt/spark/work-dir/mondo-indexer.jar",
        "--input", processed_path,
        "--index-name", "mondo",
        "--index-type", "mondo_terms",
        "--config-file", f"config/{env}.conf",
        "--template", json.dumps(template_content),
        "--env", env
    ]
    
    logger.info(f"Executing Spark indexing command: {' '.join(spark_command)}")
    
    try:
        result = subprocess.run(spark_command, capture_output=True, text=True, check=True)
        logger.info(f"Elasticsearch indexing completed: {result.stdout}")
    except subprocess.CalledProcessError as e:
        logger.error(f"Elasticsearch indexing failed: {e.stderr}")
        raise
    
    return {
        "index_name": "mondo",
        "version": version,
        "index_status": "completed"
    }


@task(name="publish_mondo")
def publish_mondo(params: Dict[str, str], indexing_result: Dict[str, str]) -> Dict[str, str]:
    """
    Publish indexed Mondo data.
    """
    logger = get_run_logger()
    color = params["color"]
    env = params["env"]
    version = indexing_result["version"]
    
    logger.info(f"Publishing Mondo data version {version} with color {color}")
    
    # Run Spark publishing job
    spark_command = [
        "kubectl", "--context=ETL", "exec", "-it", "spark-client", "--",
        "spark-submit",
        "--master", "k8s://https://kubernetes.default.svc",
        "--deploy-mode", "cluster",
        "--name", "mondo-publishing",
        "--class", "bio.ferlab.clin.etl.publish.MondoPublisher",
        "--conf", "spark.kubernetes.namespace=etl",
        "--conf", "spark.executor.instances=2",
        "--conf", "spark.executor.memory=4G",
        "--conf", "spark.driver.memory=2G",
        "--conf", f"spark.kubernetes.container.image=ferlabcr/mondo-publisher:{env}",
        "local:///opt/spark/work-dir/mondo-publisher.jar",
        "--index-name", "mondo",
        "--version", version,
        "--color", color,
        "--env", env
    ]
    
    logger.info(f"Executing Spark publishing command: {' '.join(spark_command)}")
    
    try:
        result = subprocess.run(spark_command, capture_output=True, text=True, check=True)
        logger.info(f"Publishing completed: {result.stdout}")
    except subprocess.CalledProcessError as e:
        logger.error(f"Publishing failed: {e.stderr}")
        raise
    
    return {
        "published_version": version,
        "color": color,
        "publish_time": datetime.now().isoformat()
    }


@task(name="slack")
def slack_notification(publish_result: Dict[str, str]) -> Dict[str, str]:
    """
    Send completion notification to Slack.
    """
    logger = get_run_logger()
    
    version = publish_result["published_version"]
    color = publish_result["color"]
    publish_time = publish_result["publish_time"]
    
    # Slack webhook URL from environment variable
    slack_webhook = os.getenv("SLACK_WEBHOOK_URL")
    
    if not slack_webhook:
        logger.warning("SLACK_WEBHOOK_URL not set, skipping Slack notification")
        return {"notification_sent": False}
    
    message = {
        "text": f"✅ Mondo ETL Pipeline Completed Successfully",
        "blocks": [
            {
                "type": "header",
                "text": {
                    "type": "plain_text",
                    "text": "✅ Mondo ETL Pipeline Completed"
                }
            },
            {
                "type": "section",
                "fields": [
                    {
                        "type": "mrkdwn",
                        "text": f"*Version:*\n{version}"
                    },
                    {
                        "type": "mrkdwn",
                        "text": f"*Color:*\n{color}"
                    },
                    {
                        "type": "mrkdwn",
                        "text": f"*Time:*\n{publish_time}"
                    },
                    {
                        "type": "mrkdwn",
                        "text": f"*Status:*\nSuccess"
                    }
                ]
            }
        ]
    }
    
    try:
        response = requests.post(slack_webhook, json=message)
        response.raise_for_status()
        logger.info("Slack notification sent successfully")
        return {"notification_sent": True}
    except Exception as e:
        logger.error(f"Failed to send Slack notification: {e}")
        return {"notification_sent": False}


@flow(name="etl_import_mondo", description="ETL pipeline for importing Mondo ontology data")
def etl_import_mondo(color: str = "blue"):
    """
    Main ETL pipeline for importing Mondo ontology data.
    Downloads Mondo OBO file, normalizes terms using Spark,
    indexes to Elasticsearch, publishes results, and sends notification.
    """
    logger = get_run_logger()
    logger.info("Starting Mondo ETL pipeline")
    
    # Validate parameters
    params = params_validate(color)
    
    # Download Mondo terms
    download_result = download_mondo_terms(params)
    
    # Normalize terms using Spark
    normalization_result = normalized_mondo_terms(params, download_result)
    
    # Index to Elasticsearch
    indexing_result = index_mondo_terms(params, normalization_result)
    
    # Publish results
    publish_result = publish_mondo(params, indexing_result)
    
    # Send notification
    notification_result = slack_notification(publish_result)
    
    logger.info("Mondo ETL pipeline completed successfully")
    
    return {
        "params": params,
        "download": download_result,
        "normalization": normalization_result,
        "indexing": indexing_result,
        "publishing": publish_result,
        "notification": notification_result
    }


if __name__ == "__main__":
    # Schedule type: manual
    # Start date: 2022-01-01
    # Note: For scheduled execution, deploy this flow with appropriate schedule configuration
    etl_import_mondo()