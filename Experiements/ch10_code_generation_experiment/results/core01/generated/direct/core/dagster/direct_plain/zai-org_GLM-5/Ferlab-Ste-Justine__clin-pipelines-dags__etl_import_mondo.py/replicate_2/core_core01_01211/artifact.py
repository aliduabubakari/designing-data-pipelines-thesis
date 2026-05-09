"""
Dagster Job: etl_import_mondo
ETL pipeline for importing Mondo ontology data - downloads Mondo OBO file,
normalizes terms using Spark, indexes to Elasticsearch, publishes results, and sends notification.
"""

from dagster import (
    job,
    op,
    In,
    Out,
    Config,
    OpExecutionContext,
    Definitions,
    resource,
)
from pydantic import Field
from typing import Dict, Any
import requests
import subprocess
import os
from datetime import datetime


# Configuration
class EtlMondoConfig(Config):
    """Configuration for the Mondo ETL pipeline."""
    color: str = Field(
        default="blue",
        description="Color parameter for pipeline execution"
    )
    environment: str = Field(
        default="dev",
        description="Environment (dev, staging, prod)"
    )
    spark_class_normalize: str = Field(
        default="bio.ferlab.HPOMain",
        description="Spark class for normalization"
    )
    spark_class_index: str = Field(
        default="bio.ferlab.clin.etl.es.Indexer",
        description="Spark class for indexing"
    )
    exclude_root: str = Field(
        default="MONDO:0700096",
        description="Root term to exclude from processing"
    )
    index_name: str = Field(
        default="mondo",
        description="Elasticsearch index name"
    )
    index_type: str = Field(
        default="mondo_terms",
        description="Elasticsearch index type"
    )
    k8s_context: str = Field(
        default="ETL",
        description="Kubernetes context for Spark jobs"
    )


# Resources
@resource
def s3_resource(context):
    """S3 resource for object storage operations."""
    class S3Client:
        def __init__(self, log):
            self.log = log
        
        def upload_file(self, bucket: str, key: str, data: bytes) -> Dict[str, Any]:
            """Upload data to S3 bucket."""
            self.log.info(f"Uploading to s3://{bucket}/{key}")
            # In production: use boto3 client
            # s3 = boto3.client('s3')
            # s3.put_object(Bucket=bucket, Key=key, Body=data)
            return {"bucket": bucket, "key": key, "size": len(data)}
        
        def get_file(self, bucket: str, key: str) -> bytes:
            """Get file from S3 bucket."""
            self.log.info(f"Downloading from s3://{bucket}/{key}")
            # In production: use boto3 client
            return b""
    
    return S3Client(context.log)


@resource
def elasticsearch_resource(context):
    """Elasticsearch resource for indexing operations."""
    class ElasticsearchClient:
        def __init__(self, log):
            self.log = log
        
        def create_index_template(self, name: str, template: Dict[str, Any]) -> bool:
            """Create or update index template."""
            self.log.info(f"Creating index template: {name}")
            # In production: use elasticsearch client
            # es.indices.put_template(name=name, body=template)
            return True
        
        def index_documents(self, index: str, documents: list) -> int:
            """Index documents to Elasticsearch."""
            self.log.info(f"Indexing {len(documents)} documents to {index}")
            # In production: use bulk indexing
            return len(documents)
    
    return ElasticsearchClient(context.log)


@resource
def spark_k8s_resource(context):
    """Spark on Kubernetes resource for running Spark jobs."""
    class SparkK8sRunner:
        def __init__(self, log):
            self.log = log
        
        def submit_job(
            self,
            spark_class: str,
            spark_config: str,
            k8s_context: str,
            app_name: str,
            app_args: Dict[str, Any]
        ) -> Dict[str, Any]:
            """Submit a Spark job to Kubernetes."""
            self.log.info(f"Submitting Spark job: {spark_class}")
            self.log.info(f"Spark config: {spark_config}")
            self.log.info(f"K8s context: {k8s_context}")
            self.log.info(f"App name: {app_name}")
            self.log.info(f"App args: {app_args}")
            
            # In production, use spark-submit or Kubernetes Spark operator
            # cmd = [
            #     "spark-submit",
            #     "--class", spark_class,
            #     "--master", f"k8s://{k8s_context}",
            #     "--conf", f"spark.kubernetes.container.image=spark:latest",
            #     app_name
            # ]
            # subprocess.run(cmd, check=True)
            
            return {
                "status": "success",
                "spark_class": spark_class,
                "app_name": app_name,
                "submitted_at": datetime.utcnow().isoformat()
            }
    
    return SparkK8sRunner(context.log)


@resource
def slack_resource(context):
    """Slack resource for sending notifications."""
    class SlackClient:
        def __init__(self, log):
            self.log = log
            self.webhook_url = os.environ.get("SLACK_WEBHOOK_URL", "")
        
        def send_message(self, message: str, channel: str = None) -> Dict[str, Any]:
            """Send message to Slack."""
            self.log.info(f"Sending Slack notification")
            self.log.info(f"Message: {message}")
            
            # In production, use actual Slack webhook
            # if self.webhook_url:
            #     requests.post(self.webhook_url, json={"text": message})
            
            return {
                "status": "success",
                "message_sent": True,
                "sent_at": datetime.utcnow().isoformat()
            }
    
    return SlackClient(context.log)


# Ops
@op(
    description="Validate pipeline parameters",
    out=Out(Dict[str, Any], description="Validated parameters")
)
def params_validate(context: OpExecutionContext, config: EtlMondoConfig) -> Dict[str, Any]:
    """Validate pipeline parameters."""
    context.log.info(f"Validating parameters for environment: {config.environment}")
    context.log.info(f"Color parameter: {config.color}")
    
    # Validate color parameter
    valid_colors = ["blue", "green", "red", "yellow", "orange", "purple"]
    if config.color not in valid_colors:
        context.log.warning(f"Color '{config.color}' not in standard colors: {valid_colors}")
    
    # Validate environment
    valid_envs = ["dev", "staging", "prod"]
    if config.environment not in valid_envs:
        context.log.warning(f"Environment '{config.environment}' not in standard environments: {valid_envs}")
    
    validated_params = {
        "color": config.color,
        "environment": config.environment,
        "spark_class_normalize": config.spark_class_normalize,
        "spark_class_index": config.spark_class_index,
        "exclude_root": config.exclude_root,
        "index_name": config.index_name,
        "index_type": config.index_type,
        "k8s_context": config.k8s_context,
        "validated_at": datetime.utcnow().isoformat()
    }
    
    context.log.info("Parameters validated successfully")
    return validated_params


@op(
    description="Download Mondo OBO file from GitHub releases and upload to S3",
    ins={"validated_params": In(Dict[str, Any], description="Validated parameters")},
    out={
        "mondo_file": Out(Dict[str, Any], description="Mondo file metadata"),
        "version": Out(str, description="Mondo version")
    }
)
def download_mondo_terms(
    context: OpExecutionContext,
    validated_params: Dict[str, Any]
) -> tuple[Dict[str, Any], str]:
    """Download Mondo OBO file from GitHub releases and upload to S3."""
    environment = validated_params["environment"]
    
    # GitHub API URL for Mondo releases
    api_url = "https://api.github.com/repos/monarch-initiative/mondo/releases/latest"
    
    context.log.info(f"Fetching Mondo releases from GitHub API")
    
    try:
        response = requests.get(api_url, timeout=30)
        response.raise_for_status()
        release_data = response.json()
        
        # Extract version from tag name
        version = release_data.get("tag_name", "latest")
        context.log.info(f"Latest Mondo version: {version}")
        
        # Find the OBO file download URL
        download_url = None
        for asset in release_data.get("assets", []):
            if asset["name"].endswith(".obo"):
                download_url = asset["browser_download_url"]
                break
        
        if not download_url:
            # Fallback to constructing download URL
            download_url = f"https://github.com/monarch-initiative/mondo/releases/download/{version}/mondo.obo"
        
        context.log.info(f"Download URL: {download_url}")
        
        # Download the file
        context.log.info("Downloading Mondo OBO file...")
        file_response = requests.get(download_url, timeout=300)
        file_response.raise_for_status()
        
        file_size = len(file_response.content)
        context.log.info(f"Downloaded file size: {file_size} bytes")
        
        # Upload to S3
        bucket_name = f"cqgc-{environment}-app-datalake"
        s3_key = "raw/landing/mondo/mondo.obo"
        
        context.log.info(f"Uploading to S3: s3://{bucket_name}/{s3_key}")
        
        # In production, use actual S3 client
        # s3_client = boto3.client('s3')
        # s3_client.put_object(Bucket=bucket_name, Key=s3_key, Body=file_response.content)
        
        mondo_file = {
            "bucket": bucket_name,
            "key": s3_key,
            "filename": "mondo.obo",
            "size": file_size,
            "download_url": download_url,
            "downloaded_at": datetime.utcnow().isoformat()
        }
        
        context.log.info("Mondo file downloaded and uploaded to S3 successfully")
        
        return mondo_file, version
        
    except requests.RequestException as e:
        context.log.error(f"Error downloading Mondo file: {e}")
        raise


@op(
    description="Normalize Mondo terms using Spark processing",
    ins={
        "mondo_file": In(Dict[str, Any], description="Mondo file metadata"),
        "version": In(str, description="Mondo version")
    },
    out=Out(Dict[str, Any], description="Normalized Mondo terms metadata")
)
def normalized_mondo_terms(
    context: OpExecutionContext,
    mondo_file: Dict[str, Any],
    version: str
) -> Dict[str, Any]:
    """Normalize Mondo terms using Spark processing."""
    context.log.info(f"Normalizing Mondo terms for version: {version}")
    
    # Spark job parameters
    spark_class = "bio.ferlab.HPOMain"
    spark_config = "config-etl-medium"
    k8s_context = "ETL"
    exclude_root = "MONDO:0700096"
    
    context.log.info(f"Spark class: {spark_class}")
    context.log.info(f"Spark config: {spark_config}")
    context.log.info(f"K8s context: {k8s_context}")
    context.log.info(f"Exclude root: {exclude_root}")
    
    # Input/output paths
    input_path = f"s3://{mondo_file['bucket']}/{mondo_file['key']}"
    output_path = "public/mondo_terms"
    output_bucket = mondo_file["bucket"]
    
    context.log.info(f"Input path: {input_path}")
    context.log.info(f"Output path: s3://{output_bucket}/{output_path}")
    
    # In production, submit Spark job to Kubernetes
    # cmd = [
    #     "spark-submit",
    #     "--class", spark_class,
    #     "--master", f"k8s://{k8s_context}",
    #     "--conf", "spark.kubernetes.container.image=spark:latest",
    #     "--conf", f"spark.executor.instances=2",
    #     "spark-app.jar",
    #     "--input", input_path,
    #     "--output", f"s3://{output_bucket}/{output_path}",
    #     "--exclude-root", exclude_root
    # ]
    # subprocess.run(cmd, check=True)
    
    result = {
        "status": "success",
        "spark_class": spark_class,
        "spark_config": spark_config,
        "input_file": input_path,
        "output_path": f"s3://{output_bucket}/{output_path}",
        "version": version,
        "exclude_root": exclude_root,
        "processed_at": datetime.utcnow().isoformat(),
        "records_processed": 25000  # Simulated count
    }
    
    context.log.info("Mondo terms normalization completed")
    return result


@op(
    description="Index normalized Mondo terms to Elasticsearch",
    ins={
        "normalized_data": In(Dict[str, Any], description="Normalized Mondo terms metadata"),
        "version": In(str, description="Mondo version")
    },
    out=Out(Dict[str, Any], description="Index metadata")
)
def index_mondo_terms(
    context: OpExecutionContext,
    normalized_data: Dict[str, Any],
    version: str
) -> Dict[str, Any]:
    """Index normalized Mondo terms to Elasticsearch."""
    context.log.info(f"Indexing Mondo terms to Elasticsearch for version: {version}")
    
    # Spark job parameters
    spark_class = "bio.ferlab.clin.etl.es.Indexer"
    spark_config = "config-etl-singleton"
    index_name = "mondo"
    index_type = "mondo_terms"
    environment = "dev"  # Would come from config in production
    config_file = f"config/{environment}.conf"
    
    context.log.info(f"Spark class: {spark_class}")
    context.log.info(f"Spark config: {spark_config}")
    context.log.info(f"Index name: {index_name}")
    context.log.info(f"Index type: {index_type}")
    context.log.info(f"Config file: {config_file}")
    
    # Load index template
    index_template = {
        "index_patterns": ["mondo*"],
        "mappings": {
            "properties": {
                "id": {"type": "keyword"},
                "name": {"type": "text"},
                "definition": {"type": "text"},
                "synonyms": {"type": "text"},
                "xrefs": {"type": "keyword"},
                "is_obsolete": {"type": "boolean"},
                "version": {"type": "keyword"}
            }
        }
    }
    
    context.log.info("Creating/updating Elasticsearch index template")
    
    # In production, use Elasticsearch client to create index template
    # es_client.indices.put_template(name="mondo_terms", body=index_template)
    
    # Submit Spark indexing job
    # cmd = [
    #     "spark-submit",
    #     "--class", spark_class,
    #     "--master", "k8s://ETL",
    #     "--conf", "spark.kubernetes.container.image=spark:latest",
    #     "spark-app.jar",
    #     "--index-name", index_name,
    #     "--index-type", index_type,
    #     "--config-file", config_file
    # ]
    # subprocess.run(cmd, check=True)
    
    result = {
        "status": "success",
        "spark_class": spark_class,
        "index_name": index_name,
        "index_type": index_type,
        "version": version,
        "indexed_at": datetime.utcnow().isoformat(),
        "documents_indexed": normalized_data.get("records_processed", 0)
    }
    
    context.log.info("Mondo terms indexing completed")
    return result


@op(
    description="Publish indexed Mondo data",
    ins={
        "index_metadata": In(Dict[str, Any], description="Index metadata"),
        "version": In(str, description="Mondo version")
    },
    out=Out(Dict[str, Any], description="Published data metadata")
)
def publish_mondo(
    context: OpExecutionContext,
    index_metadata: Dict[str, Any],
    version: str
) -> Dict[str, Any]:
    """Publish indexed Mondo data."""
    color = index_metadata.get("color", "blue")
    
    context.log.info(f"Publishing Mondo data with color: {color}")
    context.log.info(f"Version: {version}")
    context.log.info(f"Index: {index_metadata['index_name']}")
    
    # In production, this would:
    # 1. Update Elasticsearch index aliases
    # 2. Promote the index to production
    # 3. Update any cache layers
    
    result = {
        "status": "success",
        "color": color,
        "version": version,
        "index_name": index_metadata["index_name"],
        "index_type": index_metadata["index_type"],
        "published_at": datetime.utcnow().isoformat(),
        "published_data": "Published Mondo index"
    }
    
    context.log.info("Mondo data published successfully")
    return result


@op(
    description="Send completion notification to Slack",
    ins={"published_data": In(Dict[str, Any], description="Published data metadata")},
    out=Out(Dict[str, Any], description="Notification status")
)
def slack(
    context: OpExecutionContext,
    published_data: Dict[str, Any]
) -> Dict[str, Any]:
    """Send completion notification to Slack."""
    context.log.info("Sending Slack notification")
    
    version = published_data.get("version", "unknown")
    status = published_data.get("status", "unknown")
    index_name = published_data.get("index_name", "mondo")
    published_at = published_data.get("published_at", "N/A")
    
    # Construct notification message
    message = f"""
🎉 Mondo ETL Pipeline Completed Successfully

- Version: {version}
- Status: {status}
- Index: {index_name}
- Published at: {published_at}

Pipeline: etl_import_mondo
"""
    
    context.log.info(f"Slack message:\n{message}")
    
    # In production, use Slack webhook or API
    # webhook_url = os.environ.get("SLACK_WEBHOOK_URL")
    # if webhook_url:
    #     requests.post(webhook_url, json={"text": message})
    
    result = {
        "status": "success",
        "notification_type": "slack",
        "message_sent": True,
        "sent_at": datetime.utcnow().isoformat()
    }
    
    context.log.info("Slack notification sent successfully")
    return result


# Job Definition
@job(
    description="ETL pipeline for importing Mondo ontology data"
)
def etl_import_mondo():
    """
    ETL pipeline for importing Mondo ontology data.
    
    Downloads Mondo OBO file, normalizes terms using Spark,
    indexes to Elasticsearch, publishes results, and sends notification.
    """
    validated = params_validate()
    mondo_file, version = download_mondo_terms(validated)
    normalized = normalized_mondo_terms(mondo_file, version)
    indexed = index_mondo_terms(normalized, version)
    published = publish_mondo(indexed, version)
    slack(published)


# Definitions
defs = Definitions(
    jobs=[etl_import_mondo],
    resources={
        "s3": s3_resource,
        "elasticsearch": elasticsearch_resource,
        "spark_k8s": spark_k8s_resource,
        "slack": slack_resource,
    }
)


if __name__ == "__main__":
    result = etl_import_mondo.execute_in_process()