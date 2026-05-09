import json
import os
import subprocess
import time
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
from dagster._utils import file_relative_path


class ParamsConfig(Config):
    color: str = Field(description="Pipeline color parameter")


class DownloadConfig(Config):
    s3_bucket_prefix: str = Field(
        default="cqgc-dev-app-datalake",
        description="S3 bucket prefix with environment placeholder {env}",
    )
    environment: str = Field(default="dev", description="Environment name")


class NormalizeConfig(Config):
    spark_class: str = Field(
        default="bio.ferlab.HPOMain", description="Spark main class"
    )
    spark_config: str = Field(
        default="config-etl-medium", description="Spark configuration"
    )
    k8s_context: str = Field(default="ETL", description="Kubernetes context")
    exclude_root: str = Field(
        default="MONDO:0700096", description="Root term to exclude"
    )


class IndexConfig(Config):
    spark_class: str = Field(
        default="bio.ferlab.clin.etl.es.Indexer",
        description="Spark indexer class",
    )
    spark_config: str = Field(
        default="config-etl-singleton", description="Spark configuration"
    )
    index_name: str = Field(default="mondo", description="Elasticsearch index name")
    index_type: str = Field(default="mondo_terms", description="Index type")
    config_file: str = Field(
        default="config/dev.conf", description="Environment config file"
    )


class PublishConfig(Config):
    color: str = Field(description="Color parameter for publishing")


@resource
def s3_resource(context: OpExecutionContext):
    """Minimal S3 resource stub."""
    return {"bucket_prefix": "cqgc-dev-app-datalake"}


@resource
def elasticsearch_resource(context: OpExecutionContext):
    """Minimal Elasticsearch resource stub."""
    return {"host": "localhost", "port": 9200}


@resource
def slack_resource(context: OpExecutionContext):
    """Minimal Slack resource stub."""
    return {"webhook_url": os.getenv("SLACK_WEBHOOK_URL", "")}


@op(
    ins={"color": In(str)},
    out={"validated_params": Out(dict)},
)
def params_validate(context: OpExecutionContext, color: str) -> Dict[str, Any]:
    """Validate pipeline parameters."""
    context.log.info(f"Validating parameters with color: {color}")
    if not color:
        raise ValueError("Color parameter must be provided")
    return {"color": color, "validated": True}


@op(
    ins={"validated_params": In(dict)},
    out={"mondo_version": Out(str)},
    required_resource_keys={"s3"},
)
def download_mondo_terms(
    context: OpExecutionContext, validated_params: Dict[str, Any]
) -> str:
    """Download Mondo OBO file from GitHub releases and upload to S3."""
    # Fetch latest release info
    releases_url = "https://api.github.com/repos/monarch-initiative/mondo/releases/latest"
    response = requests.get(releases_url)
    response.raise_for_status()
    release_data = response.json()
    version = release_data["tag_name"]
    context.log.info(f"Latest Mondo release: {version}")

    # Find OBO asset
    obo_asset = None
    for asset in release_data.get("assets", []):
        if asset["name"].endswith(".obo"):
            obo_asset = asset
            break

    if not obo_asset:
        raise RuntimeError("No OBO file found in release assets")

    download_url = obo_asset["browser_download_url"]
    context.log.info(f"Downloading Mondo OBO from {download_url}")

    # Download file
    obo_response = requests.get(download_url)
    obo_response.raise_for_status()
    obo_content = obo_response.content

    # Upload to S3 (stub)
    bucket = context.resources.s3["bucket_prefix"]
    s3_key = f"raw/landing/mondo/mondo_{version}.obo"
    context.log.info(f"Uploading to S3: {bucket}/{s3_key}")
    # In a real implementation, use boto3 to upload to S3
    # For stub, just write locally
    local_path = f"/tmp/mondo_{version}.obo"
    with open(local_path, "wb") as f:
        f.write(obo_content)

    context.log.info(f"Downloaded and saved Mondo OBO version {version}")
    return version


@op(
    ins={"mondo_version": In(str), "validated_params": In(dict)},
    out={"processed_data_path": Out(str)},
)
def normalized_mondo_terms(
    context: OpExecutionContext,
    mondo_version: str,
    validated_params: Dict[str, Any],
) -> str:
    """Normalize Mondo terms using Spark processing."""
    config = NormalizeConfig()
    context.log.info(
        f"Normalizing Mondo terms version {mondo_version} with Spark"
    )
    context.log.info(f"Spark class: {config.spark_class}")
    context.log.info(f"Excluding root: {config.exclude_root}")

    # Stub Spark job execution
    # In real implementation, this would submit a Spark job to Kubernetes
    spark_command = [
        "spark-submit",
        "--class",
        config.spark_class,
        "--master",
        f"k8s://{config.k8s_context}",
        "--conf",
        f"spark.kubernetes.container.image=spark:latest",
        "--conf",
        f"spark.executor.instances=2",
        "path/to/jar.jar",
        "--input",
        f"s3a://{context.resources.s3['bucket_prefix']}/raw/landing/mondo/mondo_{mondo_version}.obo",
        "--output",
        f"s3a://{context.resources.s3['bucket_prefix']}/public/mondo_terms/{mondo_version}",
        "--exclude-root",
        config.exclude_root,
    ]
    context.log.info(f"Would run: {' '.join(spark_command)}")
    # Simulate processing
    processed_path = (
        f"s3a://{context.resources.s3['bucket_prefix']}/public/mondo_terms/{mondo_version}"
    )
    return processed_path


@op(
    ins={
        "processed_data_path": In(str),
        "mondo_version": In(str),
    },
    out={"index_name": Out(str)},
    required_resource_keys={"elasticsearch"},
)
def index_mondo_terms(
    context: OpExecutionContext,
    processed_data_path: str,
    mondo_version: str,
) -> str:
    """Index normalized Mondo terms to Elasticsearch."""
    config = IndexConfig()
    context.log.info(
        f"Indexing Mondo terms from {processed_data_path} to Elasticsearch"
    )

    # Load index template
    template_path = file_relative_path(__file__, "mondo_terms_template.json")
    with open(template_path) as f:
        template = json.load(f)

    # Stub Spark indexer job
    spark_command = [
        "spark-submit",
        "--class",
        config.spark_class,
        "--master",
        "local[*]",
        "path/to/indexer.jar",
        "--input",
        processed_data_path,
        "--es-host",
        context.resources.elasticsearch["host"],
        "--es-port",
        str(context.resources.elasticsearch["port"]),
        "--index",
        config.index_name,
        "--type",
        config.index_type,
        "--config",
        config.config_file,
    ]
    context.log.info(f"Would run: {' '.join(spark_command)}")

    # Simulate indexing
    index_name = f"{config.index_name}_{mondo_version}"
    context.log.info(f"Created Elasticsearch index: {index_name}")
    return index_name


@op(
    ins={"index_name": In(str), "mondo_version": In(str), "validated_params": In(dict)},
    out={"published": Out(bool)},
)
def publish_mondo(
    context: OpExecutionContext,
    index_name: str,
    mondo_version: str,
    validated_params: Dict[str, Any],
) -> bool:
    """Publish indexed Mondo data."""
    config = PublishConfig(color=validated_params["color"])
    context.log.info(
        f"Publishing Mondo index {index_name} version {mondo_version} with color {config.color}"
    )

    # Stub publishing logic
    # In real implementation, this might update aliases, trigger downstream processes, etc.
    publish_command = [
        "spark-submit",
        "--class",
        "bio.ferlab.clin.etl.publisher.MondoPublisher",
        "--master",
        "local[*]",
        "path/to/publisher.jar",
        "--index",
        index_name,
        "--color",
        config.color,
    ]
    context.log.info(f"Would run: {' '.join(publish_command)}")

    context.log.info("Publishing completed successfully")
    return True


@op(
    ins={"published": In(bool), "validated_params": In(dict)},
    out=Out(Nothing),
    required_resource_keys={"slack"},
)
def slack(context: OpExecutionContext, published: bool, validated_params: Dict[str, Any]) -> None:
    """Send completion notification."""
    if not published:
        context.log.error("Publishing failed, skipping notification")
        return

    color = validated_params["color"]
    message = {
        "text": f"ETL pipeline etl_import_mondo completed successfully with color {color}",
        "blocks": [
            {
                "type": "section",
                "text": {
                    "type": "mrkdwn",
                    "text": f"*ETL Import Mondo Pipeline Completed*\nColor: {color}\nStatus: Success",
                },
            }
        ],
    }

    webhook_url = context.resources.slack["webhook_url"]
    if webhook_url:
        response = requests.post(webhook_url, json=message)
        response.raise_for_status()
        context.log.info("Slack notification sent")
    else:
        context.log.warning("Slack webhook URL not configured, skipping notification")


@job(
    resource_defs={
        "s3": s3_resource,
        "elasticsearch": elasticsearch_resource,
        "slack": slack_resource,
    }
)
def etl_import_mondo():
    """ETL pipeline for importing Mondo ontology data."""
    validated = params_validate()
    version = download_mondo_terms(validated)
    processed = normalized_mondo_terms(version, validated)
    indexed = index_mondo_terms(processed, version)
    published = publish_mondo(indexed, version, validated)
    slack(published, validated)


if __name__ == "__main__":
    # Example execution with minimal config
    result = etl_import_mondo.execute_in_process(
        run_config={
            "ops": {
                "params_validate": {"inputs": {"color": {"value": "blue"}}},
            }
        }
    )
    print(f"Pipeline completed: {result.success}")