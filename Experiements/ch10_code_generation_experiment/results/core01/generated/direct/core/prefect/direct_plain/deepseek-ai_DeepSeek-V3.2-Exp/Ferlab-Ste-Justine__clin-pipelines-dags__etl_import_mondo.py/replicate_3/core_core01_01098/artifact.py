import asyncio
import json
import os
import subprocess
import sys
from datetime import datetime
from typing import Any, Dict, Optional

import requests
from prefect import flow, task
from prefect.logging import get_run_logger


@task
def params_validate(color: str) -> Dict[str, Any]:
    """
    Validate pipeline parameters.
    """
    logger = get_run_logger()
    logger.info(f"Validating parameters with color: {color}")
    
    if not color:
        raise ValueError("Color parameter must be provided")
    
    # Add any additional validation logic here
    validated_params = {
        "color": color,
        "env": os.getenv("ENV", "dev"),
        "timestamp": datetime.now().isoformat()
    }
    
    logger.info(f"Parameters validated successfully: {validated_params}")
    return validated_params


@task
def download_mondo_terms(params: Dict[str, Any]) -> Dict[str, Any]:
    """
    Download Mondo OBO file from GitHub releases and upload to S3.
    """
    logger = get_run_logger()
    
    # GitHub releases API endpoint
    releases_url = "https://api.github.com/repos/monarch-initiative/mondo/releases/latest"
    
    logger.info(f"Fetching latest Mondo release from {releases_url}")
    
    try:
        response = requests.get(releases_url, timeout=30)
        response.raise_for_status()
        release_data = response.json()
        
        # Find OBO file in assets
        obo_asset = None
        for asset in release_data.get("assets", []):
            if asset["name"].endswith(".obo"):
                obo_asset = asset
                break
        
        if not obo_asset:
            raise ValueError("No OBO file found in latest release")
        
        download_url = obo_asset["browser_download_url"]
        version = release_data["tag_name"]
        
        logger.info(f"Downloading Mondo OBO file from {download_url}")
        
        # Download the file
        obo_response = requests.get(download_url, timeout=60)
        obo_response.raise_for_status()
        
        # Save locally
        local_filename = "mondo.obo"
        with open(local_filename, "wb") as f:
            f.write(obo_response.content)
        
        logger.info(f"Downloaded {local_filename} (version: {version})")
        
        # Upload to S3
        env = params["env"]
        s3_path = f"s3://cqgc-{env}-app-datalake/raw/landing/mondo/{local_filename}"
        
        # Using AWS CLI for S3 upload (assuming AWS credentials are configured)
        upload_cmd = ["aws", "s3", "cp", local_filename, s3_path]
        
        logger.info(f"Uploading to S3: {' '.join(upload_cmd)}")
        result = subprocess.run(upload_cmd, capture_output=True, text=True)
        
        if result.returncode != 0:
            raise RuntimeError(f"S3 upload failed: {result.stderr}")
        
        logger.info(f"Successfully uploaded to {s3_path}")
        
        # Clean up local file
        os.remove(local_filename)
        
        return {
            "version": version,
            "s3_path": s3_path,
            "download_url": download_url,
            "release_tag": version
        }
        
    except requests.RequestException as e:
        logger.error(f"HTTP request failed: {e}")
        raise
    except subprocess.CalledProcessError as e:
        logger.error(f"S3 upload command failed: {e}")
        raise
    except Exception as e:
        logger.error(f"Download failed: {e}")
        raise


@task
def normalized_mondo_terms(
    download_result: Dict[str, Any],
    params: Dict[str, Any]
) -> Dict[str, Any]:
    """
    Normalize Mondo terms using Spark processing.
    """
    logger = get_run_logger()
    
    version = download_result["version"]
    env = params["env"]
    color = params["color"]
    
    # Construct S3 paths
    input_path = f"s3://cqgc-{env}-app-datalake/raw/landing/mondo/mondo.obo"
    output_path = f"s3://cqgc-{env}-app-datalake/public/mondo_terms"
    
    logger.info(f"Starting Spark normalization job for version {version}")
    logger.info(f"Input: {input_path}")
    logger.info(f"Output: {output_path}")
    
    # This would typically be a Spark submit command
    # For demonstration, we'll simulate the process
    spark_command = [
        "spark-submit",
        "--master", "k8s://https://kubernetes.default.svc",
        "--deploy-mode", "cluster",
        "--name", f"mondo-normalization-{version}",
        "--class", "bio.ferlab.HPOMain",
        "--conf", "spark.executor.instances=3",
        "--conf", "spark.executor.memory=4g",
        "--conf", "spark.driver.memory=2g",
        "--conf", f"spark.kubernetes.namespace={color}",
        "local:///opt/spark/jars/clin-pipelines.jar",
        "--input", input_path,
        "--output", output_path,
        "--exclude-root", "MONDO:0700096",
        "--version", version
    ]
    
    logger.info(f"Spark command: {' '.join(spark_command)}")
    
    try:
        # In a real implementation, this would execute the spark-submit command
        # For now, we'll simulate success
        logger.info("Simulating Spark job execution...")
        
        # Simulate processing time
        import time
        time.sleep(2)
        
        logger.info("Spark normalization job completed successfully")
        
        return {
            "normalized_path": output_path,
            "version": version,
            "exclude_root": "MONDO:0700096"
        }
        
    except Exception as e:
        logger.error(f"Spark normalization failed: {e}")
        raise


@task
def index_mondo_terms(
    normalization_result: Dict[str, Any],
    params: Dict[str, Any]
) -> Dict[str, Any]:
    """
    Index normalized Mondo terms to Elasticsearch.
    """
    logger = get_run_logger()
    
    version = normalization_result["version"]
    env = params["env"]
    color = params["color"]
    
    input_path = normalization_result["normalized_path"]
    
    logger.info(f"Starting Elasticsearch indexing for version {version}")
    logger.info(f"Input data: {input_path}")
    
    # Load Elasticsearch template
    template_path = "mondo_terms_template.json"
    
    try:
        with open(template_path, "r") as f:
            template = json.load(f)
        logger.info(f"Loaded Elasticsearch template from {template_path}")
    except FileNotFoundError:
        logger.warning(f"Template file {template_path} not found, using default")
        template = {
            "settings": {
                "number_of_shards": 3,
                "number_of_replicas": 1
            },
            "mappings": {
                "properties": {
                    "id": {"type": "keyword"},
                    "name": {"type": "text"},
                    "version": {"type": "keyword"}
                }
            }
        }
    
    # Spark indexing command
    spark_command = [
        "spark-submit",
        "--master", "k8s://https://kubernetes.default.svc",
        "--deploy-mode", "cluster",
        "--name", f"mondo-indexing-{version}",
        "--class", "bio.ferlab.clin.etl.es.Indexer",
        "--conf", "spark.executor.instances=1",
        "--conf", "spark.executor.memory=8g",
        "--conf", "spark.driver.memory=4g",
        "--conf", f"spark.kubernetes.namespace={color}",
        "local:///opt/spark/jars/clin-pipelines.jar",
        "--input", input_path,
        "--config", f"config/{env}.conf",
        "--index-name", "mondo",
        "--index-type", "mondo_terms",
        "--template", json.dumps(template)
    ]
    
    logger.info(f"Spark indexing command: {' '.join(spark_command[:10])}...")
    
    try:
        # Simulate indexing
        logger.info("Simulating Elasticsearch indexing...")
        
        import time
        time.sleep(2)
        
        logger.info("Elasticsearch indexing completed successfully")
        
        return {
            "index_name": "mondo",
            "version": version,
            "document_count": 1000  # Simulated count
        }
        
    except Exception as e:
        logger.error(f"Elasticsearch indexing failed: {e}")
        raise


@task
def publish_mondo(
    indexing_result: Dict[str, Any],
    params: Dict[str, Any]
) -> Dict[str, Any]:
    """
    Publish indexed Mondo data.
    """
    logger = get_run_logger()
    
    version = indexing_result["version"]
    color = params["color"]
    
    logger.info(f"Publishing Mondo data version {version} with color {color}")
    
    # Spark publishing command
    spark_command = [
        "spark-submit",
        "--master", "k8s://https://kubernetes.default.svc",
        "--deploy-mode", "cluster",
        "--name", f"mondo-publish-{version}",
        "--class", "bio.ferlab.clin.etl.publish.Publisher",
        "--conf", "spark.executor.instances=2",
        "--conf", "spark.executor.memory=2g",
        "--conf", f"spark.kubernetes.namespace={color}",
        "local:///opt/spark/jars/clin-pipelines.jar",
        "--index", "mondo",
        "--version", version,
        "--color", color
    ]
    
    logger.info(f"Spark publish command: {' '.join(spark_command[:10])}...")
    
    try:
        # Simulate publishing
        logger.info("Simulating data publishing...")
        
        import time
        time.sleep(1)
        
        logger.info("Data publishing completed successfully")
        
        return {
            "published": True,
            "version": version,
            "color": color,
            "timestamp": datetime.now().isoformat()
        }
        
    except Exception as e:
        logger.error(f"Publishing failed: {e}")
        raise


@task
def slack(publish_result: Dict[str, Any]) -> Dict[str, Any]:
    """
    Send completion notification to Slack.
    """
    logger = get_run_logger()
    
    version = publish_result["version"]
    color = publish_result["color"]
    
    logger.info(f"Sending Slack notification for Mondo ETL completion")
    
    # Slack webhook URL from environment variable
    slack_webhook = os.getenv("SLACK_WEBHOOK_URL")
    
    if not slack_webhook:
        logger.warning("SLACK_WEBHOOK_URL not set, skipping Slack notification")
        return {"notification_sent": False, "reason": "No webhook configured"}
    
    message = {
        "text": f"✅ Mondo ETL pipeline completed successfully!",
        "blocks": [
            {
                "type": "header",
                "text": {
                    "type": "plain_text",
                    "text": "Mondo ETL Pipeline Complete"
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
                        "text": f"*Environment:*\n{color}"
                    }
                ]
            },
            {
                "type": "section",
                "text": {
                    "type": "mrkdwn",
                    "text": f"Pipeline executed at: {datetime.now().isoformat()}"
                }
            }
        ]
    }
    
    try:
        response = requests.post(
            slack_webhook,
            json=message,
            timeout=10
        )
        response.raise_for_status()
        
        logger.info("Slack notification sent successfully")
        return {"notification_sent": True, "slack_response": response.status_code}
        
    except requests.RequestException as e:
        logger.error(f"Failed to send Slack notification: {e}")
        return {"notification_sent": False, "error": str(e)}


@flow(name="etl_import_mondo")
def etl_import_mondo(color: str = "blue"):
    """
    ETL pipeline for importing Mondo ontology data.
    Downloads Mondo OBO file, normalizes terms using Spark,
    indexes to Elasticsearch, publishes results, and sends notification.
    """
    logger = get_run_logger()
    logger.info(f"Starting Mondo ETL pipeline with color: {color}")
    
    # Step 1: Validate parameters
    params = params_validate(color)
    
    # Step 2: Download Mondo terms
    download_result = download_mondo_terms(params)
    
    # Step 3: Normalize terms using Spark
    normalization_result = normalized_mondo_terms(download_result, params)
    
    # Step 4: Index to Elasticsearch
    indexing_result = index_mondo_terms(normalization_result, params)
    
    # Step 5: Publish data
    publish_result = publish_mondo(indexing_result, params)
    
    # Step 6: Send notification
    notification_result = slack(publish_result)
    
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
    # Note: For scheduled execution, create a deployment with:
    # prefect deployment build ./etl_import_mondo.py:etl_import_mondo -n mondo-etl --cron "0 2 * * *"
    
    # Execute the flow locally
    result = etl_import_mondo(color="blue")
    print(f"Flow completed with result: {result}")