from prefect import flow, task
from prefect.tasks import task_inputs
from typing import Dict, Any
import requests
import boto3
from botocore.exceptions import ClientError
import subprocess
import json
from time import sleep
from prefect_slack import SlackWebhook
from prefect_slack.messages import send_incoming_webhook_message

@task
def params_validate(color: str) -> Dict[str, Any]:
    """
    Validate pipeline parameters
    """
    if not color:
        raise ValueError("Color parameter is required")
    return {"color": color}

@task
def download_mondo_terms(params: Dict[str, Any]) -> Dict[str, Any]:
    """
    Download Mondo OBO file from GitHub releases and upload to S3
    """
    # Download from GitHub releases
    releases_url = "https://api.github.com/repos/monarch-initiative/mondo/releases/latest"
    response = requests.get(releases_url)
    response.raise_for_status()
    release_data = response.json()
    
    # Find OBO file asset
    obo_asset = None
    for asset in release_data.get("assets", []):
        if asset["name"].endswith(".obo"):
            obo_asset = asset
            break
    
    if not obo_asset:
        raise ValueError("No OBO file found in latest release")
    
    # Download OBO file
    obo_response = requests.get(obo_asset["browser_download_url"])
    obo_response.raise_for_status()
    obo_content = obo_response.content
    
    # Upload to S3
    s3_client = boto3.client("s3")
    bucket_name = f"cqgc-{params.get('env', 'dev')}-app-datalake"
    s3_key = "raw/landing/mondo/mondo.obo"
    
    try:
        s3_client.put_object(
            Bucket=bucket_name,
            Key=s3_key,
            Body=obo_content,
            ContentType="text/plain"
        )
    except ClientError as e:
        raise Exception(f"Failed to upload to S3: {e}")
    
    return {
        "version": release_data["tag_name"],
        "s3_path": f"s3://{bucket_name}/{s3_key}"
    }

@task
def normalized_mondo_terms(download_result: Dict[str, Any], params: Dict[str, Any]) -> Dict[str, Any]:
    """
    Normalize Mondo terms using Spark processing
    """
    env = params.get("env", "dev")
    spark_config = "config-etl-medium"
    k8s_context = "ETL"
    exclude_root = "MONDO:0700096"
    
    # Construct Spark submit command
    cmd = [
        "spark-submit",
        "--master", f"k8s://https://kubernetes.default.svc",
        "--deploy-mode", "cluster",
        "--name", "mondo-normalization",
        "--class", "bio.ferlab.HPOMain",
        "--conf", f"spark.kubernetes.context={k8s_context}",
        "--conf", f"spark.kubernetes.container.image=registry.gitlab.com/ferlab/fer2:latest",
        "--conf", f"spark.kubernetes.namespace=etl-{env}",
        "--conf", f"spark.driver.extraJavaOptions=-Dconfig.file=config/{env}.conf",
        "--conf", f"spark.executor.extraJavaOptions=-Dconfig.file=config/{env}.conf",
        f"local:///app/jars/clin-pipelines.jar",
        "--exclude-root", exclude_root,
        "--input", download_result["s3_path"],
        "--output", f"s3://cqgc-{env}-app-datalake/public/mondo_terms"
    ]
    
    # Execute Spark job
    result = subprocess.run(cmd, capture_output=True, text=True)
    if result.returncode != 0:
        raise Exception(f"Spark job failed: {result.stderr}")
    
    return {
        "processed_path": f"s3://cqgc-{env}-app-datalake/public/mondo_terms",
        "version": download_result["version"]
    }

@task
def index_mondo_terms(normalized_result: Dict[str, Any], params: Dict[str, Any]) -> Dict[str, Any]:
    """
    Index normalized Mondo terms to Elasticsearch
    """
    env = params.get("env", "dev")
    spark_config = "config-etl-singleton"
    k8s_context = "ETL"
    
    # Construct Spark submit command for indexing
    cmd = [
        "spark-submit",
        "--master", f"k8s://https://kubernetes.default.svc",
        "--deploy-mode", "cluster",
        "--name", "mondo-indexing",
        "--class", "bio.ferlab.clin.etl.es.Indexer",
        "--conf", f"spark.kubernetes.context={k8s_context}",
        "--conf", f"spark.kubernetes.container.image=registry.gitlab.com/ferlab/fer2:latest",
        "--conf", f"spark.kubernetes.namespace=etl-{env}",
        "--conf", f"spark.driver.extraJavaOptions=-Dconfig.file=config/{env}.conf",
        "--conf", f"spark.executor.extraJavaOptions=-Dconfig.file=config/{env}.conf",
        f"local:///app/jars/clin-pipelines.jar",
        "--index", "mondo",
        "--index-type", "mondo_terms",
        "--input", normalized_result["processed_path"],
        "--config", f"config/{env}.conf"
    ]
    
    # Execute Spark job
    result = subprocess.run(cmd, capture_output=True, text=True)
    if result.returncode != 0:
        raise Exception(f"Indexing Spark job failed: {result.stderr}")
    
    return {
        "indexed": True,
        "version": normalized_result["version"]
    }

@task
def publish_mondo(index_result: Dict[str, Any], params: Dict[str, Any]) -> Dict[str, Any]:
    """
    Publish indexed Mondo data
    """
    # In a real implementation, this would handle the publishing logic
    # For now, just return success status
    return {
        "published": True,
        "version": index_result["version"],
        "color": params["color"]
    }

@task
def slack(publish_result: Dict[str, Any]) -> bool:
    """
    Send completion notification to Slack
    """
    webhook_url = "https://hooks.slack.com/services/YOUR/WEBHOOK/URL"  # Should be configured as Prefect secret
    
    message = f"""
    Mondo ETL Pipeline Completed Successfully!
    Version: {publish_result['version']}
    Color: {publish_result['color']}
    Status: Published successfully
    """
    
    try:
        send_incoming_webhook_message(
            webhook_url=webhook_url,
            text=message
        )
        return True
    except Exception as e:
        print(f"Failed to send Slack notification: {e}")
        return False

@flow
def etl_import_mondo(color: str, env: str = "dev"):
    """
    ETL pipeline for importing Mondo ontology data
    """
    # Validate parameters
    validated_params = params_validate(color)
    validated_params["env"] = env
    
    # Download Mondo terms
    download_result = download_mondo_terms(validated_params)
    
    # Normalize terms with Spark
    normalized_result = normalized_mondo_terms(download_result, validated_params)
    
    # Index to Elasticsearch
    index_result = index_mondo_terms(normalized_result, validated_params)
    
    # Publish results
    publish_result = publish_mondo(index_result, validated_params)
    
    # Send notification
    notification_result = slack(publish_result)
    
    return {
        "status": "completed",
        "version": publish_result["version"],
        "notification_sent": notification_result
    }

if __name__ == "__main__":
    # Manual execution - schedule would be configured via deployment
    etl_import_mondo(color="blue", env="dev")