import os
import json
import requests
import boto3
import subprocess
from datetime import datetime
from typing import Dict, Any, Optional

from dagster import op, job, Nothing, DynamicOut, DynamicOutput, Out, Output, In
from dagster.config import Field
from dagster import Config, ConfigurableResource

# ==================== RESOURCES ====================

class S3Resource(ConfigurableResource):
    """S3 resource for data lake access"""
    aws_access_key_id: str = os.getenv("AWS_ACCESS_KEY_ID", "")
    aws_secret_access_key: str = os.getenv("AWS_SECRET_ACCESS_KEY", "")
    region: str = os.getenv("AWS_REGION", "us-east-1")
    
    def get_client(self):
        return boto3.client(
            "s3",
            aws_access_key_id=self.aws_access_key_id,
            aws_secret_access_key=self.aws_secret_access_key,
            region_name=self.region
        )

class GitHubResource(ConfigurableResource):
    """GitHub resource for Mondo releases"""
    token: str = os.getenv("GITHUB_TOKEN", "")
    
    def get_headers(self):
        return {
            "Authorization": f"token {self.token}",
            "Accept": "application/vnd.github.v3+json"
        }

class SlackResource(ConfigurableResource):
    """Slack resource for notifications"""
    webhook_url: str = os.getenv("SLACK_WEBHOOK_URL", "")
    
    def send_notification(self, message: str):
        if not self.webhook_url:
            return
        try:
            requests.post(
                self.webhook_url,
                json={"text": message},
                timeout=10
            )
        except Exception as e:
            print(f"Failed to send Slack notification: {e}")

# ==================== CONFIGS ====================

class PipelineConfig(Config):
    """Pipeline configuration"""
    color: str = Field(str, description="Pipeline color parameter")
    env: str = Field(str, default_value=os.getenv("ENV", "dev"), description="Environment")

# ==================== OPS ====================

@op
def params_validate(config: PipelineConfig) -> str:
    """Validate pipeline parameters"""
    if not config.color:
        raise ValueError("Color parameter is required")
    if not isinstance(config.color, str):
        raise TypeError("Color must be a string")
    return config.color

@op(required_resource_keys={"github", "s3"})
def download_mondo_terms(color: str, config: PipelineConfig, 
                         github: GitHubResource, s3: S3Resource) -> DynamicOut[Dict[str, Any]]:
    """
    Download Mondo OBO file from GitHub releases and upload to S3.
    Implements version checking to skip if already up-to-date.
    """
    # Get latest Mondo release
    response = requests.get(
        "https://api.github.com/repos/monarch-initiative/mondo/releases/latest",
        headers=github.get_headers()
    )
    response.raise_for_status()
    release = response.json()
    version = release["tag_name"]
    
    # Check if we already have this version in S3
    s3_client = s3.get_client()
    bucket = f"cqgc-{config.env}-app-datalake"
    s3_key = f"raw/landing/mondo/mondo_{version}.obo"
    
    try:
        s3_client.head_object(Bucket=bucket, Key=s3_key)
        print(f"Mondo {version} already exists in S3, skipping download")
        # Return empty dynamic output to skip downstream steps
        return
    except s3_client.exceptions.NoSuchKey:
        pass
    
    # Find OBO asset in release
    obo_asset = None
    for asset in release["assets"]:
        if asset["name"].endswith(".obo"):
            obo_asset = asset
            break
    
    if not obo_asset:
        raise ValueError("No OBO file found in release assets")
    
    # Download OBO file
    download_url = obo_asset["browser_download_url"]
    response = requests.get(download_url, stream=True)
    response.raise_for_status()
    
    # Upload to S3
    s3_client.upload_fileobj(
        response.raw,
        bucket,
        s3_key,
        ExtraArgs={"ContentType": "text/plain"}
    )
    
    print(f"Uploaded mondo_{version}.obo to s3://{bucket}/{s3_key}")
    
    # Yield dynamic output with metadata for downstream steps
    yield DynamicOutput(
        {
            "version": version,
            "s3_path": f"s3://{bucket}/{s3_key}",
            "color": color,
            "bucket": bucket,
            "env": config.env
        },
        mapping_key=f"mondo_{version}"
    )

@op(required_resource_keys={})
def normalized_mondo_terms(download_info: Dict[str, Any]) -> Dict[str, Any]:
    """
    Normalize Mondo terms using Spark processing.
    Mechanism: spark_job - runs bio.ferlab.HPOMain with config-etl-medium
    """
    version = download_info["version"]
    env = download_info["env"]
    s3_input = download_info["s3_path"]
    bucket = download_info["bucket"]
    
    # Output path for normalized terms
    output_path = f"s3://{bucket}/public/mondo_terms/{version}/"
    
    # Build spark-submit command
    # Note: This assumes spark-submit is available in PATH and proper Kubernetes context
    cmd = [
        "spark-submit",
        "--class", "bio.ferlab.HPOMain",
        "--conf", "spark.kubernetes.context=ETL",
        "--conf", "spark.kubernetes.namespace=etl",
        "--conf", "spark.kubernetes.container.image=ferlab/spark:latest",
        "--conf", "spark.executor.instances=2",
        "--conf", "spark.executor.memory=4g",
        "--conf", "spark.driver.memory=2g",
        "--conf", f"spark.kubernetes.driverEnv.EXCLUDE_ROOT=MONDO:0700096",
        "--conf", f"spark.kubernetes.driverEnv.INPUT_PATH={s3_input}",
        "--conf", f"spark.kubernetes.driverEnv.OUTPUT_PATH={output_path}",
        "--conf", f"spark.kubernetes.driverEnv.ENV={env}",
        "--master", "k8s://https://kubernetes.default.svc.cluster.local:443",
        "--deploy-mode", "cluster",
        "local:///opt/spark/jobs/hpo-main.jar"
    ]
    
    print(f"Running Spark job: {' '.join(cmd)}")
    try:
        result = subprocess.run(cmd, check=True, capture_output=True, text=True)
        print(f"Spark job completed: {result.stdout}")
    except subprocess.CalledProcessError as e:
        print(f"Spark job failed: {e.stderr}")
        raise
    
    return {
        **download_info,
        "normalized_path": output_path
    }

@op(required_resource_keys={})
def index_mondo_terms(normalized_info: Dict[str, Any]) -> Dict[str, Any]:
    """
    Index normalized Mondo terms to Elasticsearch.
    Mechanism: spark_job - runs bio.ferlab.clin.etl.es.Indexer
    """
    version = normalized_info["version"]
    env = normalized_info["env"]
    bucket = normalized_info["bucket"]
    input_path = normalized_info["normalized_path"]
    
    # Elasticsearch index configuration
    index_name = "mondo"
    index_type = "mondo_terms"
    config_file = f"config/{env}.conf"
    template_path = "mondo_terms_template.json"
    
    # Read template file
    with open(template_path, 'r') as f:
        template = json.load(f)
    
    # Build spark-submit command
    cmd = [
        "spark-submit",
        "--class", "bio.ferlab.clin.etl.es.Indexer",
        "--conf", "spark.kubernetes.context=ETL",
        "--conf", "spark.kubernetes.namespace=etl",
        "--conf", "spark.kubernetes.container.image=ferlab/spark:latest",
        "--conf", "spark.executor.instances=1",
        "--conf", "spark.executor.memory=4g",
        "--conf", "spark.driver.memory=2g",
        "--conf", f"spark.kubernetes.driverEnv.INPUT_PATH={input_path}",
        "--conf", f"spark.kubernetes.driverEnv.INDEX_NAME={index_name}",
        "--conf", f"spark.kubernetes.driverEnv.INDEX_TYPE={index_type}",
        "--conf", f"spark.kubernetes.driverEnv.CONFIG_FILE={config_file}",
        "--conf", f"spark.kubernetes.driverEnv.TEMPLATE={json.dumps(template)}",
        "--conf", f"spark.kubernetes.driverEnv.ENV={env}",
        "--master", "k8s://https://kubernetes.default.svc.cluster.local:443",
        "--deploy-mode", "cluster",
        "local:///opt/spark/jobs/es-indexer.jar"
    ]
    
    print(f"Running Spark index job: {' '.join(cmd)}")
    try:
        result = subprocess.run(cmd, check=True, capture_output=True, text=True)
        print(f"Index job completed: {result.stdout}")
    except subprocess.CalledProcessError as e:
        print(f"Index job failed: {e.stderr}")
        raise
    
    return {
        **normalized_info,
        "index_name": index_name,
        "index_type": index_type
    }

@op(required_resource_keys={})
def publish_mondo(index_info: Dict[str, Any], color: str) -> Dict[str, Any]:
    """
    Publish indexed Mondo data.
    Mechanism: spark_job with color parameter
    """
    version = index_info["version"]
    env = index_info["env"]
    index_name = index_info["index_name"]
    
    # Build spark-submit command for publishing
    # Note: Publishing might involve creating aliases or updating configurations
    cmd = [
        "spark-submit",
        "--class", "bio.ferlab.clin.etl.publish.Publisher",
        "--conf", "spark.kubernetes.context=ETL",
        "--conf", "spark.kubernetes.namespace=etl",
        "--conf", "spark.kubernetes.container.image=ferlab/spark:latest",
        "--conf", "spark.executor.instances=1",
        "--conf", "spark.executor.memory=2g",
        "--conf", "spark.driver.memory=1g",
        "--conf", f"spark.kubernetes.driverEnv.INDEX_NAME={index_name}",
        "--conf", f"spark.kubernetes.driverEnv.COLOR={color}",
        "--conf", f"spark.kubernetes.driverEnv.ENV={env}",
        "--conf", f"spark.kubernetes.driverEnv.VERSION={version}",
        "--master", "k8s://https://kubernetes.default.svc.cluster.local:443",
        "--deploy-mode", "cluster",
        "local:///opt/spark/jobs/publisher.jar"
    ]
    
    print(f"Running publish job: {' '.join(cmd)}")
    try:
        result = subprocess.run(cmd, check=True, capture_output=True, text=True)
        print(f"Publish job completed: {result.stdout}")
    except subprocess.CalledProcessError as e:
        print(f"Publish job failed: {e.stderr}")
        raise
    
    return {
        **index_info,
        "published": True,
        "publish_time": datetime.utcnow().isoformat()
    }

@op(required_resource_keys={"slack"})
def slack(publish_info: Dict[str, Any], slack: SlackResource) -> Nothing:
    """Send completion notification to Slack"""
    version = publish_info.get("version", "unknown")
    env = publish_info.get("env", "unknown")
    color = publish_info.get("color", "unknown")
    
    message = (
        f":white_check_mark: Mondo ETL pipeline completed successfully!\n"
        f"• Version: {version}\n"
        f"• Environment: {env}\n"
        f"• Color: {color}\n"
        f"• Published: {publish_info.get('publish_time', 'unknown')}"
    )
    
    slack.send_notification(message)
    print(f"Slack notification sent: {message}")
    
    return Nothing()

# ==================== JOB ====================

@job(
    resource_defs={
        "github": GitHubResource,
        "s3": S3Resource,
        "slack": SlackResource
    },
    config_schema= PipelineConfig
)
def etl_import_mondo():
    """
    ETL pipeline for importing Mondo ontology data.
    Linear topology with version-based conditional execution.
    """
    # Step 1: Validate parameters
    validated_color = params_validate()
    
    # Step 2: Download Mondo terms (with version checking)
    # Using dynamic output to conditionally skip downstream steps if already up-to-date
    download_infos = download_mondo_terms(validated_color)
    
    # Step 3: Normalize Mondo terms (mapped over dynamic outputs)
    normalized_infos = normalized_mondo_terms.map(download_infos)
    
    # Step 4: Index Mondo terms (mapped)
    indexed_infos = index_mondo_terms.map(normalized_infos)
    
    # Step 5: Publish Mondo (mapped)
    published_infos = publish_mondo.map(indexed_infos, validated_color)
    
    # Step 6: Send Slack notification (mapped)
    slack.map(published_infos)

# ==================== MAIN ====================

if __name__ == "__main__":
    # Example execution with config
    result = etl_import_mondo.execute_in_process(
        run_config={
            "resources": {
                "github": {
                    "config": {
                        "token": os.getenv("GITHUB_TOKEN", "")
                    }
                },
                "s3": {
                    "config": {
                        "aws_access_key_id": os.getenv("AWS_ACCESS_KEY_ID", ""),
                        "aws_secret_access_key": os.getenv("AWS_SECRET_ACCESS_KEY", ""),
                        "region": os.getenv("AWS_REGION", "us-east-1")
                    }
                },
                "slack": {
                    "config": {
                        "webhook_url": os.getenv("SLACK_WEBHOOK_URL", "")
                    }
                }
            },
            "ops": {
                "params_validate": {
                    "config": {
                        "color": "blue",  # Example color
                        "env": os.getenv("ENV", "dev")
                    }
                }
            }
        }
    )
    
    if result.success:
        print("Pipeline executed successfully")
    else:
        print(f"Pipeline failed: {result.all_events}")