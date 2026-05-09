from prefect import flow, task
from prefect.tasks import task_inputs
from typing import Optional
import requests
import boto3
from botocore.exceptions import ClientError
import subprocess
import json
import time
from datetime import datetime
import os

@task
def params_validate(color: str) -> str:
    """
    Validate pipeline parameters.
    """
    if color not in ['blue', 'green']:
        raise ValueError("Color parameter must be 'blue' or 'green'")
    return color

@task
def download_mondo_terms() -> str:
    """
    Download Mondo OBO file from GitHub releases and upload to S3.
    Returns the version string of the downloaded file.
    """
    # Get latest release info from GitHub API
    releases_url = "https://api.github.com/repos/monarch-initiative/mondo/releases/latest"
    response = requests.get(releases_url)
    response.raise_for_status()
    release_data = response.json()
    
    # Find the OBO file asset
    obo_asset = None
    for asset in release_data['assets']:
        if asset['name'].endswith('.obo'):
            obo_asset = asset
            break
    
    if not obo_asset:
        raise ValueError("No OBO file found in latest release")
    
    # Download the file
    obo_response = requests.get(obo_asset['browser_download_url'])
    obo_response.raise_for_status()
    
    # Upload to S3
    s3_client = boto3.client('s3')
    bucket_name = f"cqgc-{os.getenv('ENV', 'dev')}-app-datalake"
    s3_key = "raw/landing/mondo/mondo.obo"
    
    try:
        s3_client.put_object(
            Bucket=bucket_name,
            Key=s3_key,
            Body=obo_response.content
        )
    except ClientError as e:
        raise Exception(f"Failed to upload to S3: {e}")
    
    return release_data['tag_name']

@task
def normalized_mondo_terms(version: str, exclude_root: str = "MONDO:0700096") -> bool:
    """
    Normalize Mondo terms using Spark processing.
    """
    env = os.getenv('ENV', 'dev')
    spark_config = "config-etl-medium"
    
    cmd = [
        "spark-submit",
        "--master", "k8s://https://kubernetes.default.svc",
        "--deploy-mode", "cluster",
        "--name", "mondo-normalization",
        "--conf", f"spark.kubernetes.context=ETL",
        "--conf", f"spark.kubernetes.namespace=etl",
        "--conf", f"spark.executor.instances=3",
        "--class", "bio.ferlab.HPOMain",
        "--jars", "/path/to/required/jars.jar",
        f"--exclude-root={exclude_root}",
        f"--input=s3a://cqgc-{env}-app-datalake/raw/landing/mondo/mondo.obo",
        f"--output=s3a://cqgc-{env}-app-datalake/public/mondo_terms/{version}"
    ]
    
    try:
        result = subprocess.run(cmd, check=True, capture_output=True, text=True)
        return result.returncode == 0
    except subprocess.CalledProcessError as e:
        raise Exception(f"Spark job failed: {e.stderr}")

@task
def index_mondo_terms(version: str, color: str) -> bool:
    """
    Index normalized Mondo terms to Elasticsearch.
    """
    env = os.getenv('ENV', 'dev')
    spark_config = "config-etl-singleton"
    
    # Load Elasticsearch template
    with open('mondo_terms_template.json', 'r') as f:
        template_config = json.load(f)
    
    cmd = [
        "spark-submit",
        "--master", "k8s://https://kubernetes.default.svc",
        "--deploy-mode", "cluster",
        "--name", "mondo-indexing",
        "--conf", f"spark.kubernetes.context=ETL",
        "--conf", f"spark.kubernetes.namespace=etl",
        "--class", "bio.ferlab.clin.etl.es.Indexer",
        "--jars", "/path/to/elasticsearch/jars.jar",
        f"--config-file=config/{env}.conf",
        f"--index-name=mondo-{color}",
        "--index-type=mondo_terms",
        f"--input=s3a://cqgc-{env}-app-datalake/public/mondo_terms/{version}",
        f"--template='{json.dumps(template_config)}'"
    ]
    
    try:
        result = subprocess.run(cmd, check=True, capture_output=True, text=True)
        return result.returncode == 0
    except subprocess.CalledProcessError as e:
        raise Exception(f"Indexing job failed: {e.stderr}")

@task
def publish_mondo(version: str, color: str) -> bool:
    """
    Publish indexed Mondo data.
    """
    # Implementation would update routing/load balancer configuration
    # to point to the new index (blue/green deployment pattern)
    print(f"Publishing Mondo index version {version} with color {color}")
    return True

@task
def slack_notification(success: bool, version: str) -> bool:
    """
    Send completion notification to Slack.
    """
    webhook_url = os.getenv('SLACK_WEBHOOK_URL')
    if not webhook_url:
        print("Slack webhook URL not configured")
        return False
    
    message = {
        "text": f"Mondo ETL pipeline {'completed successfully' if success else 'failed'}",
        "blocks": [
            {
                "type": "section",
                "text": {
                    "type": "mrkdwn",
                    "text": f"*Mondo ETL Pipeline Status*\nVersion: {version}\nStatus: {'✅ Success' if success else '❌ Failure'}\nTime: {datetime.now().isoformat()}"
                }
            }
        ]
    }
    
    try:
        response = requests.post(webhook_url, json=message)
        response.raise_for_status()
        return True
    except Exception as e:
        print(f"Failed to send Slack notification: {e}")
        return False

@flow
def etl_import_mondo(color: str = "blue"):
    """
    ETL pipeline for importing Mondo ontology data.
    """
    # Validate parameters
    validated_color = params_validate(color)
    
    # Download and get version
    version = download_mondo_terms()
    
    # Check if this version was already processed (version checking)
    # This would typically check a metadata store or database
    print(f"Processing Mondo version: {version}")
    
    # Process with Spark
    normalization_success = normalized_mondo_terms(version)
    if not normalization_success:
        slack_notification(False, version)
        raise Exception("Mondo normalization failed")
    
    # Index to Elasticsearch
    indexing_success = index_mondo_terms(version, validated_color)
    if not indexing_success:
        slack_notification(False, version)
        raise Exception("Mondo indexing failed")
    
    # Publish results
    publish_success = publish_mondo(version, validated_color)
    if not publish_success:
        slack_notification(False, version)
        raise Exception("Mondo publication failed")
    
    # Send success notification
    slack_notification(True, version)
    
    print("Mondo ETL pipeline completed successfully")

if __name__ == '__main__':
    # Manual execution - for scheduled runs would use Prefect deployment
    etl_import_mondo()