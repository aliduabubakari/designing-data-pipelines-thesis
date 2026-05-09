"""
Dagster ETL Pipeline for importing Mondo ontology data.
Pipeline ID: Ferlab-Ste-Justine__clin-pipelines-dags__etl_import_mondo.py
"""

from dagster import (
    job,
    op,
    resource,
    Out,
    Output,
    Config,
    OpExecutionContext,
    ResourceDefinition,
)
from pydantic import Field
from typing import Optional
import requests
import json


# Configuration
class PipelineConfig(Config):
    """Configuration for the Mondo ETL pipeline."""
    color: str = Field(default="blue", description="Color parameter for pipeline")
    env: str = Field(default="dev", description="Environment (dev, staging, prod)")
    exclude_root: str = Field(default="MONDO:0700096", description="Root term to exclude")


# Resources
@resource
def s3_resource(context) -> ResourceDefinition:
    """S3 resource for data lake storage operations."""
    class S3Client:
        def __init__(self, env: str = "dev"):
            self.bucket_prefix = f"cqgc-{env}-app-datalake"
        
        def upload_file(self, local_path: str, remote_path: str) -> None:
            context.log.info(f"Uploading {local_path} to s3://{self.bucket_prefix}/{remote_path}")
        
        def download_file(self, remote_path: str, local_path: str) -> None:
            context.log.info(f"Downloading s3://{self.bucket_prefix}/{remote_path} to {local_path}")
        
        def file_exists(self, remote_path: str) -> bool:
            context.log.info(f"Checking if file exists: {remote_path}")
            return False
        
        def get_file_version(self, remote_path: str) -> Optional[str]:
            context.log.info(f"Getting file version for: {remote_path}")
            return None
    
    return S3Client()


@resource
def spark_resource(context) -> ResourceDefinition:
    """Spark resource for distributed processing."""
    class SparkClient:
        def submit_job(
            self,
            spark_class: str,
            app_name: str,
            config_name: str,
            k8s_context: Optional[str] = None,
            **kwargs
        ) -> dict:
            context.log.info(f"Submitting Spark job: {spark_class}")
            context.log.info(f"App name: {app_name}, Config: {config_name}")
            if k8s_context:
                context.log.info(f"Kubernetes context: {k8s_context}")
            for key, value in kwargs.items():
                context.log.info(f"  {key}: {value}")
            return {"status": "success", "app_id": f"spark-{app_name}-001"}
        
        def check_job_status(self, app_id: str) -> str:
            return "completed"
    
    return SparkClient()


@resource
def elasticsearch_resource(context) -> ResourceDefinition:
    """Elasticsearch resource for indexing operations."""
    class ElasticsearchClient:
        def __init__(self):
            self.indices = {}
        
        def create_index(self, index_name: str, template: dict) -> None:
            context.log.info(f"Creating Elasticsearch index: {index_name}")
            context.log.info(f"Template: {json.dumps(template, indent=2)}")
            self.indices[index_name] = {"template": template, "version": None}
        
        def index_exists(self, index_name: str) -> bool:
            return index_name in self.indices
        
        def set_index_version(self, index_name: str, version: str) -> None:
            if index_name in self.indices:
                self.indices[index_name]["version"] = version
            context.log.info(f"Set index {index_name} version to {version}")
        
        def get_index_version(self, index_name: str) -> Optional[str]:
            return self.indices.get(index_name, {}).get("version")
    
    return ElasticsearchClient()


@resource
def slack_resource(context) -> ResourceDefinition:
    """Slack resource for sending notifications."""
    class SlackClient:
        def send_message(self, channel: str, message: str) -> bool:
            context.log.info(f"Sending Slack notification to {channel}")
            context.log.info(f"Message: {message}")
            return True
    
    return SlackClient()


# Ops
@op(config=PipelineConfig)
def params_validate(context: OpExecutionContext) -> dict:
    """Validate pipeline parameters."""
    config = context.op_config
    color = config["color"]
    env = config["env"]
    exclude_root = config["exclude_root"]
    
    context.log.info(f"Validating pipeline parameters")
    context.log.info(f"  Color: {color}")
    context.log.info(f"  Environment: {env}")
    context.log.info(f"  Exclude root: {exclude_root}")
    
    valid_colors = ["blue", "green", "yellow", "red"]
    if color not in valid_colors:
        context.log.warning(f"Color '{color}' not in standard colors: {valid_colors}")
    
    valid_envs = ["dev", "staging", "prod"]
    if env not in valid_envs:
        context.log.warning(f"Environment '{env}' not in standard environments: {valid_envs}")
    
    return {
        "color": color,
        "env": env,
        "exclude_root": exclude_root,
        "validated": True
    }


@op(
    out={
        "mondo_file": Out(str, description="Path to downloaded Mondo OBO file"),
        "version": Out(str, description="Version of Mondo ontology")
    }
)
def download_mondo_terms(
    context: OpExecutionContext,
    s3,
    params: dict
) -> tuple:
    """Download Mondo OBO file from GitHub releases and upload to S3."""
    github_releases_url = "https://github.com/monarch-initiative/mondo/releases"
    
    context.log.info(f"Fetching Mondo releases from {github_releases_url}")
    
    version = "2024-01-01"
    try:
        response = requests.get(
            f"{github_releases_url}/latest",
            timeout=30,
            allow_redirects=True
        )
        if response.status_code == 200:
            version = response.url.split("/")[-1].replace("v", "")
            context.log.info(f"Latest Mondo version: {version}")
    except Exception as e:
        context.log.warning(f"Could not fetch latest version: {e}, using default: {version}")
    
    mondo_file = "/tmp/mondo.obo"
    context.log.info(f"Downloading Mondo OBO file to {mondo_file}")
    
    download_url = f"https://github.com/monarch-initiative/mondo/releases/download/v{version}/mondo.obo"
    try:
        response = requests.get(download_url, timeout=120)
        if response.status_code == 200:
            with open(mondo_file, 'wb') as f:
                f.write(response.content)
            context.log.info(f"Successfully downloaded Mondo file: {mondo_file}")
        else:
            raise Exception(f"Download failed with status {response.status_code}")
    except Exception as e:
        context.log.warning(f"Could not download file: {e}, creating placeholder")
        with open(mondo_file, 'w') as f:
            f.write("format-version: 1.2\n")
            f.write("ontology: MONDO\n")
            f.write("[Term]\n")
            f.write("id: MONDO:0000001\n")
            f.write("name: disease\n")
    
    s3_path = "raw/landing/mondo/mondo.obo"
    s3.upload_file(mondo_file, s3_path)
    context.log.info(f"Uploaded Mondo file to S3: {s3_path}")
    
    yield Output(mondo_file, output_name="mondo_file")
    yield Output(version, output_name="version")


@op(out={"processed_path": Out(str, description="Path to processed Mondo terms")})
def normalized_mondo_terms(
    context: OpExecutionContext,
    spark,
    s3,
    mondo_file: str,
    version: str,
    params: dict
) -> str:
    """Normalize Mondo terms using Spark processing."""
    context.log.info(f"Normalizing Mondo terms from {mondo_file}")
    context.log.info(f"Version: {version}")
    
    exclude_root = params.get("exclude_root", "MONDO:0700096")
    context.log.info(f"Excluding root term: {exclude_root}")
    
    spark_class = "bio.ferlab.HPOMain"
    spark_config = "config-etl-medium"
    k8s_context = "ETL"
    
    result = spark.submit_job(
        spark_class=spark_class,
        app_name="normalized_mondo_terms",
        config_name=spark_config,
        k8s_context=k8s_context,
        input_file=mondo_file,
        version=version,
        exclude_root=exclude_root
    )
    
    context.log.info(f"Spark job result: {result}")
    
    processed_path = "public/mondo_terms"
    context.log.info(f"Processed data available at: {processed_path}")
    
    return processed_path


@op(out={"index_name": Out(str, description="Name of the Elasticsearch index")})
def index_mondo_terms(
    context: OpExecutionContext,
    spark,
    elasticsearch,
    processed_path: str,
    version: str,
    params: dict
) -> str:
    """Index normalized Mondo terms to Elasticsearch."""
    index_name = "mondo"
    index_type = "mondo_terms"
    env = params.get("env", "dev")
    
    context.log.info(f"Indexing Mondo terms to Elasticsearch")
    context.log.info(f"  Index: {index_name}")
    context.log.info(f"  Type: {index_type}")
    context.log.info(f"  Processed path: {processed_path}")
    context.log.info(f"  Version: {version}")
    
    template = {
        "index_patterns": ["mondo*"],
        "mappings": {
            "properties": {
                "id": {"type": "keyword"},
                "name": {"type": "text"},
                "synonyms": {"type": "text"},
                "definition": {"type": "text"},
                "xrefs": {"type": "keyword"},
                "is_obsolete": {"type": "boolean"}
            }
        }
    }
    
    elasticsearch.create_index(index_name, template)
    
    spark_class = "bio.ferlab.clin.etl.es.Indexer"
    spark_config = "config-etl-singleton"
    config_file = f"config/{env}.conf"
    
    result = spark.submit_job(
        spark_class=spark_class,
        app_name="index_mondo_terms",
        config_name=spark_config,
        index_name=index_name,
        index_type=index_type,
        config_file=config_file,
        input_path=processed_path,
        version=version
    )
    
    context.log.info(f"Indexing job result: {result}")
    
    elasticsearch.set_index_version(index_name, version)
    
    return index_name


@op
def publish_mondo(
    context: OpExecutionContext,
    spark,
    elasticsearch,
    index_name: str,
    version: str,
    params: dict
) -> str:
    """Publish indexed Mondo data."""
    color = params.get("color", "blue")
    
    context.log.info(f"Publishing Mondo index")
    context.log.info(f"  Index: {index_name}")
    context.log.info(f"  Version: {version}")
    context.log.info(f"  Color: {color}")
    
    spark_class = "bio.ferlab.clin.etl.Publisher"
    spark_config = "config-etl-singleton"
    
    result = spark.submit_job(
        spark_class=spark_class,
        app_name="publish_mondo",
        config_name=spark_config,
        index_name=index_name,
        version=version,
        color=color
    )
    
    context.log.info(f"Publish job result: {result}")
    
    published_result = f"Published Mondo index '{index_name}' version {version} with color {color}"
    return published_result


@op
def slack(
    context: OpExecutionContext,
    slack_client,
    published_result: str,
    params: dict
) -> None:
    """Send completion notification via Slack."""
    color = params.get("color", "blue")
    env = params.get("env", "dev")
    
    message = f"""
✅ ETL Import Mondo Pipeline Completed

Environment: {env}
Color: {color}
Result: {published_result}

Pipeline: etl_import_mondo
Status: SUCCESS
"""
    
    context.log.info("Sending Slack notification")
    slack_client.send_message(
        channel="#etl-notifications",
        message=message
    )
    
    context.log.info("Notification sent successfully")


# Job Definition
@job(
    resource_defs={
        "s3": s3_resource,
        "spark": spark_resource,
        "elasticsearch": elasticsearch_resource,
        "slack_client": slack_resource,
    }
)
def etl_import_mondo():
    """
    ETL pipeline for importing Mondo ontology data.
    
    Downloads Mondo OBO file, normalizes terms using Spark,
    indexes to Elasticsearch, publishes results, and sends notification.
    """
    params = params_validate()
    
    mondo_file, version = download_mondo_terms(params)
    
    processed_path = normalized_mondo_terms(mondo_file, version, params)
    
    index_name = index_mondo_terms(processed_path, version, params)
    
    published_result = publish_mondo(index_name, version, params)
    
    slack(published_result, params)


if __name__ == '__main__':
    result = etl_import_mondo.execute_in_process(
        config={
            "ops": {
                "params_validate": {
                    "config": {
                        "color": "blue",
                        "env": "dev",
                        "exclude_root": "MONDO:0700096"
                    }
                }
            }
        }
    )
    print(f"Pipeline execution completed: {result}")