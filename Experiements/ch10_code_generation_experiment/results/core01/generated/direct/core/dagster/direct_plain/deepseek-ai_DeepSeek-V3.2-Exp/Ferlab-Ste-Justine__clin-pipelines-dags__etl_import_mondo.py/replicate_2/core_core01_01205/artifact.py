import json
import os
import subprocess
import tempfile
from typing import Any, Dict

import requests
from dagster import (
    Config,
    Field,
    In,
    Nothing,
    OpExecutionContext,
    Out,
    job,
    op,
    resource,
)
from pydantic import BaseModel


class ParamsConfig(Config):
    color: str = Field(description="Deployment color parameter")


class DownloadConfig(Config):
    github_releases_url: str = Field(
        default="https://api.github.com/repos/monarch-initiative/mondo/releases",
        description="GitHub releases API URL",
    )
    s3_bucket_raw: str = Field(
        default="cqgc-dev-app-datalake/raw/landing/mondo",
        description="S3 bucket path for raw Mondo file",
    )


class NormalizeConfig(Config):
    spark_class: str = Field(
        default="bio.ferlab.HPOMain", description="Spark main class"
    )
    spark_config: str = Field(
        default="config-etl-medium", description="Spark configuration profile"
    )
    k8s_context: str = Field(default="ETL", description="Kubernetes context")
    exclude_root: str = Field(
        default="MONDO:0700096", description="Root term to exclude"
    )
    s3_bucket_public: str = Field(
        default="cqgc-dev-app-datalake/public/mondo_terms",
        description="S3 bucket path for processed terms",
    )


class IndexConfig(Config):
    spark_class: str = Field(
        default="bio.ferlab.clin.etl.es.Indexer",
        description="Spark indexer class",
    )
    spark_config: str = Field(
        default="config-etl-singleton",
        description="Spark configuration profile",
    )
    index_name: str = Field(default="mondo", description="Elasticsearch index name")
    index_type: str = Field(
        default="mondo_terms", description="Elasticsearch index type"
    )
    config_file: str = Field(
        default="config/dev.conf", description="Environment configuration file"
    )
    template_path: str = Field(
        default="mondo_terms_template.json",
        description="Path to Elasticsearch index template",
    )


class PublishConfig(Config):
    color: str = Field(description="Deployment color parameter")


class SlackConfig(Config):
    webhook_url: str = Field(
        default=os.getenv("SLACK_WEBHOOK_URL", ""),
        description="Slack webhook URL",
    )


class S3Resource:
    def __init__(self, _context):
        self.client = None  # In a real implementation, initialize boto3 client

    def upload_file(self, local_path: str, s3_path: str):
        print(f"[S3] Uploading {local_path} to {s3_path}")
        # Placeholder for actual S3 upload logic
        return True

    def download_file(self, s3_path: str, local_path: str):
        print(f"[S3] Downloading {s3_path} to {local_path}")
        # Placeholder for actual S3 download logic
        return True


class ElasticsearchResource:
    def __init__(self, _context):
        self.client = None  # In a real implementation, initialize ES client

    def index_exists(self, index_name: str):
        print(f"[ES] Checking if index {index_name} exists")
        return False

    def create_index(self, index_name: str, template: Dict[str, Any]):
        print(f"[ES] Creating index {index_name} with template")
        return True


@resource
def s3_resource(_context):
    return S3Resource(_context)


@resource
def es_resource(_context):
    return ElasticsearchResource(_context)


@op(
    ins={"color": In(str)},
    out={"validated_params": Out(dict)},
)
def params_validate(context: OpExecutionContext, color: str) -> Dict[str, Any]:
    """Validate pipeline parameters."""
    context.log.info(f"Validating parameters with color: {color}")
    if not color:
        raise ValueError("Parameter 'color' is required")
    return {"color": color, "status": "validated"}


@op(
    ins={"validated_params": In(dict)},
    out={"download_result": Out(dict)},
    config_schema=DownloadConfig.to_config_schema(),
)
def download_mondo_terms(
    context: OpExecutionContext, validated_params: Dict[str, Any]
) -> Dict[str, Any]:
    """Download Mondo OBO file from GitHub releases and upload to S3."""
    config = DownloadConfig(**context.op_config)
    context.log.info("Downloading Mondo OBO file from GitHub releases")

    # Fetch latest release info
    response = requests.get(config.github_releases_url)
    response.raise_for_status()
    releases = response.json()
    if not releases:
        raise ValueError("No releases found")

    latest = releases[0]
    version = latest.get("tag_name", "unknown")
    assets = latest.get("assets", [])

    # Find OBO asset
    obo_asset = next(
        (asset for asset in assets if asset.get("name", "").endswith(".obo")), None
    )
    if not obo_asset:
        raise ValueError("No OBO file found in latest release")

    download_url = obo_asset["browser_download_url"]
    context.log.info(f"Downloading Mondo version {version} from {download_url}")

    # Download file
    response = requests.get(download_url)
    response.raise_for_status()

    with tempfile.NamedTemporaryFile(suffix=".obo", delete=False) as tmp:
        tmp.write(response.content)
        tmp_path = tmp.name

    # Upload to S3
    s3_path = f"{config.s3_bucket_raw}/mondo.obo"
    context.resources.s3.upload_file(tmp_path, s3_path)

    os.unlink(tmp_path)

    return {
        "version": version,
        "s3_path": s3_path,
        "local_path": tmp_path,
        "download_url": download_url,
    }


@op(
    ins={"download_result": In(dict)},
    out={"normalized_result": Out(dict)},
    config_schema=NormalizeConfig.to_config_schema(),
    required_resource_keys={"s3"},
)
def normalized_mondo_terms(
    context: OpExecutionContext, download_result: Dict[str, Any]
) -> Dict[str, Any]:
    """Normalize Mondo terms using Spark processing."""
    config = NormalizeConfig(**context.op_config)
    version = download_result.get("version", "unknown")
    s3_input_path = download_result.get("s3_path")

    context.log.info(
        f"Normalizing Mondo terms version {version} with exclude_root={config.exclude_root}"
    )

    # Download input file from S3 to local
    local_input = tempfile.NamedTemporaryFile(suffix=".obo", delete=False).name
    context.resources.s3.download_file(s3_input_path, local_input)

    # Simulate Spark job execution
    spark_cmd = [
        "spark-submit",
        "--class",
        config.spark_class,
        "--master",
        f"k8s://https://kubernetes.default.svc",
        "--conf",
        f"spark.kubernetes.context={config.k8s_context}",
        "--conf",
        f"spark.profiles={config.spark_config}",
        "--conf",
        f"spark.kubernetes.namespace=etl",
        "--conf",
        f"spark.app.args=--input {local_input} --output {config.s3_bucket_public} --exclude-root {config.exclude_root}",
        "path/to/spark/jar.jar",
    ]

    context.log.info(f"Executing Spark command: {' '.join(spark_cmd)}")
    # In a real implementation, use subprocess or SparkSubmitOperator
    # result = subprocess.run(spark_cmd, capture_output=True, text=True)
    # if result.returncode != 0:
    #     raise RuntimeError(f"Spark job failed: {result.stderr}")

    os.unlink(local_input)

    return {
        "version": version,
        "output_path": config.s3_bucket_public,
        "exclude_root": config.exclude_root,
    }


@op(
    ins={"normalized_result": In(dict)},
    out={"index_result": Out(dict)},
    config_schema=IndexConfig.to_config_schema(),
    required_resource_keys={"s3", "es"},
)
def index_mondo_terms(
    context: OpExecutionContext, normalized_result: Dict[str, Any]
) -> Dict[str, Any]:
    """Index normalized Mondo terms to Elasticsearch."""
    config = IndexConfig(**context.op_config)
    version = normalized_result.get("version", "unknown")
    output_path = normalized_result.get("output_path")

    context.log.info(f"Indexing Mondo terms version {version} to Elasticsearch")

    # Load index template
    if os.path.exists(config.template_path):
        with open(config.template_path, "r") as f:
            template = json.load(f)
    else:
        template = {"settings": {}, "mappings": {}}
        context.log.warning(
            f"Template file {config.template_path} not found, using empty template"
        )

    # Check if index already exists
    if context.resources.es.index_exists(config.index_name):
        context.log.info(f"Index {config.index_name} already exists, skipping")
        return {
            "version": version,
            "index_name": config.index_name,
            "indexed": False,
            "reason": "already_exists",
        }

    # Simulate Spark indexing job
    spark_cmd = [
        "spark-submit",
        "--class",
        config.spark_class,
        "--master",
        "local[*]",
        "--conf",
        f"spark.profiles={config.spark_config}",
        "--conf",
        f"spark.app.args=--input {output_path} --index {config.index_name} --type {config.index_type} --config {config.config_file}",
        "path/to/spark/jar.jar",
    ]

    context.log.info(f"Executing Spark index command: {' '.join(spark_cmd)}")
    # result = subprocess.run(spark_cmd, capture_output=True, text=True)
    # if result.returncode != 0:
    #     raise RuntimeError(f"Spark indexing failed: {result.stderr}")

    # Create index with template
    context.resources.es.create_index(config.index_name, template)

    return {
        "version": version,
        "index_name": config.index_name,
        "indexed": True,
        "template_used": config.template_path,
    }


@op(
    ins={"index_result": In(dict)},
    out={"publish_result": Out(dict)},
    config_schema=PublishConfig.to_config_schema(),
)
def publish_mondo(
    context: OpExecutionContext, index_result: Dict[str, Any]
) -> Dict[str, Any]:
    """Publish indexed Mondo data."""
    config = PublishConfig(**context.op_config)
    version = index_result.get("version", "unknown")
    index_name = index_result.get("index_name")

    context.log.info(
        f"Publishing Mondo index {index_name} version {version} with color={config.color}"
    )

    # Simulate publishing step
    # In a real implementation, this might involve updating aliases, triggering downstream processes, etc.
    publish_cmd = [
        "kubectl",
        "exec",
        "deployment/mondo-publisher",
        "--",
        "publish",
        "--color",
        config.color,
        "--version",
        version,
    ]

    context.log.info(f"Executing publish command: {' '.join(publish_cmd)}")
    # result = subprocess.run(publish_cmd, capture_output=True, text=True)
    # if result.returncode != 0:
    #     raise RuntimeError(f"Publish failed: {result.stderr}")

    return {
        "version": version,
        "color": config.color,
        "published": True,
        "index_name": index_name,
    }


@op(
    ins={"publish_result": In(dict)},
    out=Out(Nothing),
    config_schema=SlackConfig.to_config_schema(),
)
def slack(context: OpExecutionContext, publish_result: Dict[str, Any]):
    """Send completion notification to Slack."""
    config = SlackConfig(**context.op_config)
    version = publish_result.get("version", "unknown")
    color = publish_result.get("color", "unknown")

    if not config.webhook_url:
        context.log.warning("Slack webhook URL not configured, skipping notification")
        return

    message = {
        "text": f"✅ Mondo ETL pipeline completed successfully!\nVersion: {version}\nColor: {color}\nTime: {context.run_id}",
        "username": "Mondo ETL Bot",
        "icon_emoji": ":dna:",
    }

    try:
        response = requests.post(config.webhook_url, json=message)
        response.raise_for_status()
        context.log.info("Slack notification sent successfully")
    except Exception as e:
        context.log.error(f"Failed to send Slack notification: {e}")
        raise


@job(
    resource_defs={
        "s3": s3_resource,
        "es": es_resource,
    }
)
def etl_import_mondo():
    """ETL pipeline for importing Mondo ontology data."""
    validated = params_validate()
    downloaded = download_mondo_terms(validated)
    normalized = normalized_mondo_terms(downloaded)
    indexed = index_mondo_terms(normalized)
    published = publish_mondo(indexed)
    slack(published)


if __name__ == "__main__":
    # Example execution with minimal configuration
    result = etl_import_mondo.execute_in_process(
        run_config={
            "ops": {
                "params_validate": {"inputs": {"color": "blue"}},
                "download_mondo_terms": {
                    "config": {
                        "github_releases_url": "https://api.github.com/repos/monarch-initiative/mondo/releases",
                        "s3_bucket_raw": "cqgc-dev-app-datalake/raw/landing/mondo",
                    }
                },
                "normalized_mondo_terms": {
                    "config": {
                        "spark_class": "bio.ferlab.HPOMain",
                        "spark_config": "config-etl-medium",
                        "k8s_context": "ETL",
                        "exclude_root": "MONDO:0700096",
                        "s3_bucket_public": "cqgc-dev-app-datalake/public/mondo_terms",
                    }
                },
                "index_mondo_terms": {
                    "config": {
                        "spark_class": "bio.ferlab.clin.etl.es.Indexer",
                        "spark_config": "config-etl-singleton",
                        "index_name": "mondo",
                        "index_type": "mondo_terms",
                        "config_file": "config/dev.conf",
                        "template_path": "mondo_terms_template.json",
                    }
                },
                "publish_mondo": {"config": {"color": "blue"}},
                "slack": {
                    "config": {"webhook_url": os.getenv("SLACK_WEBHOOK_URL", "")}
                },
            }
        }
    )
    print(f"Pipeline execution result: {result.success}")