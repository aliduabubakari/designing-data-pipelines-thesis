import json
import os
import subprocess
import time
from datetime import datetime
from typing import Dict, Any, Optional

import requests
from prefect import flow, task
from prefect.futures import PrefectFuture
from prefect.tasks import task_input_hash
from prefect.context import get_run_context


@task(name="params_validate", retries=2, retry_delay_seconds=10)
def params_validate(color: str) -> Dict[str, Any]:
    """
    Validate pipeline parameters.
    """
    if not color:
        raise ValueError("Parameter 'color' is required")
    
    # Add any additional validation logic here
    valid_colors = ["blue", "green", "red"]
    if color not in valid_colors:
        raise ValueError(f"Invalid color '{color}'. Must be one of {valid_colors}")
    
    return {"color": color, "validated_at": datetime.utcnow().isoformat()}


@task(name="download_mondo_terms", retries=3, retry_delay_seconds=30)
def download_mondo_terms(params: Dict[str, Any]) -> Dict[str, Any]:
    """
    Download Mondo OBO file from GitHub releases and upload to S3.
    """
    # Get the latest release from GitHub
    releases_url = "https://api.github.com/repos/monarch-initiative/mondo/releases/latest"
    response = requests.get(releases_url)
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
    
    # Download the OBO file
    obo_url = obo_asset["browser_download_url"]
    obo_response = requests.get(obo_url)
    obo_response.raise_for_status()
    
    # Save locally
    local_path = "mondo.obo"
    with open(local_path, "wb") as f:
        f.write(obo_response.content)
    
    # Upload to S3 (simulated - replace with actual S3 upload)
    env = os.getenv("ENV", "dev")
    bucket = f"cqgc-{env}-app-datalake"
    s3_key = f"raw/landing/mondo/mondo_{release_data['tag_name']}.obo"
    
    # In a real implementation, use boto3 or similar
    print(f"Would upload {local_path} to s3://{bucket}/{s3_key}")
    
    return {
        "local_file": local_path,
        "version": release_data["tag_name"],
        "s3_location": f"s3://{bucket}/{s3_key}",
        "download_url": obo_url
    }


@task(name="normalized_mondo_terms", retries=2, retry_delay_seconds=60)
def normalized_mondo_terms(download_result: Dict[str, Any], exclude_root: str = "MONDO:0700096") -> Dict[str, Any]:
    """
    Normalize Mondo terms using Spark processing.
    """
    # Simulate Spark job execution
    # In production, this would use spark-submit or a Kubernetes job
    
    spark_class = "bio.ferlab.HPOMain"
    spark_config = "config-etl-medium"
    k8s_context = "ETL"
    
    # Check if file exists
    local_file = download_result["local_file"]
    if not os.path.exists(local_file):
        raise FileNotFoundError(f"File {local_file} not found")
    
    # Simulate processing
    print(f"Running Spark job with class {spark_class}")
    print(f"Config: {spark_config}")
    print(f"K8s context: {k8s_context}")
    print(f"Excluding root: {exclude_root}")
    print(f"Processing file: {local_file}")
    
    # Simulate output generation
    env = os.getenv("ENV", "dev")
    output_path = f"cqgc-{env}-app-datalake/public/mondo_terms"
    
    # In a real implementation, this would be a spark-submit command
    # command = [
    #     "spark-submit",
    #     "--class", spark_class,
    #     "--master", f"k8s://https://kubernetes.default.svc",
    #     "--deploy-mode", "cluster",
    #     "--conf", f"spark.kubernetes.context={k8s_context}",
    #     "--conf", f"spark.kubernetes.namespace=spark",
    #     "path/to/jar.jar",
    #     "--input", local_file,
    #     "--output", output_path,
    #     "--exclude-root", exclude_root
    # ]
    
    return {
        "processed_data": output_path,
        "input_version": download_result["version"],
        "excluded_root": exclude_root,
        "processed_at": datetime.utcnow().isoformat()
    }


@task(name="index_mondo_terms", retries=2, retry_delay_seconds=60)
def index_mondo_terms(processing_result: Dict[str, Any], 
                      template_path: str = "mondo_terms_template.json") -> Dict[str, Any]:
    """
    Index normalized Mondo terms to Elasticsearch.
    """
    # Simulate Spark job for indexing
    spark_class = "bio.ferlab.clin.etl.es.Indexer"
    spark_config = "config-etl-singleton"
    index_name = "mondo"
    index_type = "mondo_terms"
    env = os.getenv("ENV", "dev")
    config_file = f"config/{env}.conf"
    
    # Load template if exists
    template_content = {}
    if os.path.exists(template_path):
        with open(template_path, "r") as f:
            template_content = json.load(f)
    
    print(f"Running indexer Spark job with class {spark_class}")
    print(f"Config: {spark_config}")
    print(f"Index name: {index_name}")
    print(f"Index type: {index_type}")
    print(f"Config file: {config_file}")
    print(f"Input data: {processing_result['processed_data']}")
    
    # Simulate indexing
    # In a real implementation, this would be a spark-submit command
    # command = [
    #     "spark-submit",
    #     "--class", spark_class,
    #     "--master", f"k8s://https://kubernetes.default.svc",
    #     "--deploy-mode", "cluster",
    #     "--conf", f"spark.kubernetes.namespace=spark",
    #     "path/to/jar.jar",
    #     "--config", config_file,
    #     "--index-name", index_name,
    #     "--index-type", index_type,
    #     "--input", processing_result["processed_data"]
    # ]
    
    return {
        "index_name": index_name,
        "index_type": index_type,
        "document_count": 1000,  # Simulated count
        "indexed_at": datetime.utcnow().isoformat(),
        "input_version": processing_result["input_version"]
    }


@task(name="publish_mondo", retries=2, retry_delay_seconds=30)
def publish_mondo(indexing_result: Dict[str, Any], color: str) -> Dict[str, Any]:
    """
    Publish indexed Mondo data.
    """
    # Simulate publishing step
    print(f"Publishing Mondo index with color: {color}")
    print(f"Index: {indexing_result['index_name']}")
    print(f"Version: {indexing_result['input_version']}")
    
    # In a real implementation, this might involve:
    # 1. Creating aliases in Elasticsearch
    # 2. Updating metadata
    # 3. Triggering downstream processes
    
    return {
        "published": True,
        "color": color,
        "index_name": indexing_result["index_name"],
        "version": indexing_result["input_version"],
        "published_at": datetime.utcnow().isoformat()
    }


@task(name="slack", retries=1)
def slack(publish_result: Dict[str, Any]) -> Dict[str, Any]:
    """
    Send completion notification.
    """
    # Simulate Slack notification
    # In production, use Slack webhook or Prefect notifications
    
    webhook_url = os.getenv("SLACK_WEBHOOK_URL")
    message = {
        "text": f"Mondo ETL pipeline completed successfully!",
        "blocks": [
            {
                "type": "section",
                "text": {
                    "type": "mrkdwn",
                    "text": f"*Mondo ETL Pipeline Complete*"
                }
            },
            {
                "type": "section",
                "fields": [
                    {
                        "type": "mrkdwn",
                        "text": f"*Status:* Success"
                    },
                    {
                        "type": "mrkdwn",
                        "text": f"*Color:* {publish_result['color']}"
                    },
                    {
                        "type": "mrkdwn",
                        "text": f"*Version:* {publish_result['version']}"
                    },
                    {
                        "type": "mrkdwn",
                        "text": f"*Published At:* {publish_result['published_at']}"
                    }
                ]
            }
        ]
    }
    
    if webhook_url:
        try:
            response = requests.post(webhook_url, json=message)
            response.raise_for_status()
            print("Slack notification sent successfully")
        except Exception as e:
            print(f"Failed to send Slack notification: {e}")
    else:
        print("Slack webhook URL not configured. Would send:")
        print(json.dumps(message, indent=2))
    
    return {
        "notification_sent": webhook_url is not None,
        "timestamp": datetime.utcnow().isoformat()
    }


@flow(name="etl_import_mondo", description="ETL pipeline for importing Mondo ontology data")
def etl_import_mondo(color: str = "blue", exclude_root: str = "MONDO:0700096"):
    """
    Main ETL flow for importing Mondo ontology data.
    Downloads Mondo OBO file, normalizes terms using Spark,
    indexes to Elasticsearch, publishes results, and sends notification.
    """
    print(f"Starting Mondo ETL pipeline with color: {color}")
    
    # Step 1: Validate parameters
    validation_result = params_validate(color)
    
    # Step 2: Download Mondo terms
    download_result = download_mondo_terms(validation_result)
    
    # Step 3: Normalize terms using Spark
    processing_result = normalized_mondo_terms(download_result, exclude_root)
    
    # Step 4: Index to Elasticsearch
    indexing_result = index_mondo_terms(processing_result)
    
    # Step 5: Publish results
    publish_result = publish_mondo(indexing_result, color)
    
    # Step 6: Send notification
    notification_result = slack(publish_result)
    
    print("Mondo ETL pipeline completed successfully")
    return {
        "validation": validation_result,
        "download": download_result,
        "processing": processing_result,
        "indexing": indexing_result,
        "publishing": publish_result,
        "notification": notification_result
    }


if __name__ == "__main__":
    # Manual execution - schedule would be configured via deployment
    # For scheduling: Use Prefect deployments with cron schedule if needed
    # Example: "@daily" or "0 2 * * *" for 2 AM daily
    
    # Run the flow with default parameters
    result = etl_import_mondo()
    print("Flow execution completed")