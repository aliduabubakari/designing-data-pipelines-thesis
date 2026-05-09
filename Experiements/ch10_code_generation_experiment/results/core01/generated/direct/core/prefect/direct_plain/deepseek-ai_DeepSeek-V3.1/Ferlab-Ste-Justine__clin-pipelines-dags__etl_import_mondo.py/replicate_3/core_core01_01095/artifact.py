from prefect import flow, task
from prefect.tasks import task_input_hash
from datetime import datetime, timedelta
from typing import Optional
import requests
import boto3
from botocore.exceptions import ClientError
import subprocess
import json
import time
from prefect.blocks.notifications import SlackWebhook
from prefect.context import get_run_context

@task(retries=2, retry_delay_seconds=10)
def params_validate(color: str) -> str:
    """Validate pipeline parameters"""
    if not color or not isinstance(color, str):
        raise ValueError("Color parameter must be a non-empty string")
    return color

@task(retries=3, retry_delay_seconds=30, cache_key_fn=task_input_hash)
def download_mondo_terms() -> dict:
    """Download Mondo OBO file from GitHub releases and upload to S3"""
    # Get latest Mondo release
    releases_url = "https://api.github.com/repos/monarch-initiative/mondo/releases/latest"
    response = requests.get(releases_url)
    response.raise_for_status()
    release_data = response.json()
    
    # Find OBO file asset
    obo_asset = None
    for asset in release_data.get('assets', []):
        if asset['name'].endswith('.obo'):
            obo_asset = asset
            break
    
    if not obo_asset:
        raise ValueError("No OBO file found in latest release")
    
    # Download OBO file
    obo_response = requests.get(obo_asset['browser_download_url'])
    obo_response.raise_for_status()
    obo_content = obo_response.content
    
    # Upload to S3
    s3_client = boto3.client('s3')
    bucket_name = f"cqgc-{get_run_context().flow_run.parameters.get('env', 'dev')}-app-datalake"
    s3_key = "raw/landing/mondo/mondo.obo"
    
    try:
        s3_client.put_object(
            Bucket=bucket_name,
            Key=s3_key,
            Body=obo_content,
            Metadata={'version': release_data['tag_name']}
        )
    except ClientError as e:
        raise Exception(f"Failed to upload to S3: {e}")
    
    return {
        'version': release_data['tag_name'],
        's3_location': f"s3://{bucket_name}/{s3_key}"
    }

@task
def normalized_mondo_terms(download_result: dict, exclude_root: str = "MONDO:0700096") -> str:
    """Normalize Mondo terms using Spark processing"""
    env = get_run_context().flow_run.parameters.get('env', 'dev')
    spark_command = [
        "spark-submit",
        "--class", "bio.ferlab.HPOMain",
        "--master", "k8s://https://kubernetes.default.svc",
        "--deploy-mode", "cluster",
        "--conf", "spark.kubernetes.container.image=ghcr.io/ferlabhub/clin-pipelines:latest",
        "--conf", f"spark.kubernetes.namespace=etl-{env}",
        "--conf", "spark.executor.instances=3",
        "--conf", "spark.executor.memory=4G",
        "--conf", "spark.driver.memory=2G",
        "--conf", f"spark.kubernetes.context=ETL-{env.upper()}",
        f"--arg=input_path={download_result['s3_location']}",
        f"--arg=output_path=s3://cqgc-{env}-app-datalake/public/mondo_terms",
        f"--arg=exclude_root={exclude_root}",
        "/app/jars/clin-pipelines.jar"
    ]
    
    try:
        result = subprocess.run(spark_command, capture_output=True, text=True, check=True)
        return f"s3://cqgc-{env}-app-datalake/public/mondo_terms"
    except subprocess.CalledProcessError as e:
        raise Exception(f"Spark job failed: {e.stderr}")

@task
def index_mondo_terms(normalized_path: str, version: str) -> str:
    """Index normalized Mondo terms to Elasticsearch"""
    env = get_run_context().flow_run.parameters.get('env', 'dev')
    
    # Load Elasticsearch template
    template_path = "mondo_terms_template.json"
    with open(template_path, 'r') as f:
        template_content = json.load(f)
    
    spark_command = [
        "spark-submit",
        "--class", "bio.ferlab.clin.etl.es.Indexer",
        "--master", "k8s://https://kubernetes.default.svc",
        "--deploy-mode", "cluster",
        "--conf", "spark.kubernetes.container.image=ghcr.io/ferlabhub/clin-pipelines:latest",
        "--conf", f"spark.kubernetes.namespace=etl-{env}",
        "--conf", "spark.executor.instances=1",
        "--conf", "spark.executor.memory=8G",
        "--conf", "spark.driver.memory=4G",
        "--conf", f"spark.kubernetes.context=ETL-{env.upper()}",
        f"--arg=input_path={normalized_path}",
        f"--arg=index_name=mondo",
        f"--arg=config_file=config/{env}.conf",
        f"--arg=version={version}",
        "/app/jars/clin-pipelines.jar"
    ]
    
    try:
        result = subprocess.run(spark_command, capture_output=True, text=True, check=True)
        return "mondo"
    except subprocess.CalledProcessError as e:
        raise Exception(f"Indexing job failed: {e.stderr}")

@task
def publish_mondo(index_name: str, color: str) -> str:
    """Publish indexed Mondo data"""
    env = get_run_context().flow_run.parameters.get('env', 'dev')
    
    spark_command = [
        "spark-submit",
        "--class", "bio.ferlab.clin.etl.publish.Publisher",
        "--master", "k8s://https://kubernetes.default.svc",
        "--deploy-mode", "cluster",
        "--conf", "spark.kubernetes.container.image=ghcr.io/ferlabhub/clin-pipelines:latest",
        "--conf", f"spark.kubernetes.namespace=etl-{env}",
        "--conf", "spark.executor.instances=2",
        "--conf", "spark.executor.memory=2G",
        "--conf", "spark.driver.memory=1G",
        "--conf", f"spark.kubernetes.context=ETL-{env.upper()}",
        f"--arg=index_name={index_name}",
        f"--arg=color={color}",
        f"--arg=env={env}",
        "/app/jars/clin-pipelines.jar"
    ]
    
    try:
        result = subprocess.run(spark_command, capture_output=True, text=True, check=True)
        return f"Published Mondo index {index_name} with color {color}"
    except subprocess.CalledProcessError as e:
        raise Exception(f"Publishing job failed: {e.stderr}")

@task
def slack(publish_result: str) -> bool:
    """Send completion notification to Slack"""
    try:
        slack_block = SlackWebhook.load("clin-pipelines-slack")
        message = f"Mondo ETL pipeline completed successfully: {publish_result}"
        slack_block.notify(message)
        return True
    except Exception as e:
        print(f"Failed to send Slack notification: {e}")
        return False

@flow(name="etl_import_mondo", retries=1, retry_delay_seconds=300)
def etl_import_mondo(color: str, env: str = "dev"):
    """ETL pipeline for importing Mondo ontology data"""
    # Validate parameters
    validated_color = params_validate(color)
    
    # Download Mondo terms
    download_result = download_mondo_terms()
    
    # Normalize terms with Spark
    normalized_path = normalized_mondo_terms(download_result)
    
    # Index to Elasticsearch
    index_name = index_mondo_terms(normalized_path, download_result['version'])
    
    # Publish results
    publish_result = publish_mondo(index_name, validated_color)
    
    # Send notification
    slack(publish_result)

if __name__ == "__main__":
    # Manual execution - for scheduled deployment use Prefect deployment configuration
    etl_import_mondo(color="green", env="dev")