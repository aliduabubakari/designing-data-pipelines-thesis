import json
import os
import subprocess
import tempfile
from typing import Dict, Any

import requests
from dagster import (
    Config,
    In,
    Nothing,
    OpExecutionContext,
    Out,
    job,
    op,
    Field as DagsterField,
    get_dagster_logger,
)
from dagster._utils import file_relative_path

logger = get_dagster_logger()


class ParamsValidateConfig(Config):
    color: str = DagsterField(
        default="green",
        description="Deployment color (e.g., green, blue)",
    )


@op(
    out={
        "validated_params": Out(dict, description="Validated pipeline parameters"),
    }
)
def params_validate(context: OpExecutionContext, config: ParamsValidateConfig):
    """Validate pipeline parameters."""
    color = config.color
    if color not in ["green", "blue"]:
        raise ValueError(f"Invalid color '{color}'. Must be 'green' or 'blue'.")
    context.log.info(f"Validated color parameter: {color}")
    return {"color": color}


@op(
    ins={
        "validated_params": In(dict, description="Validated parameters"),
    },
    out={
        "mondo_version": Out(str, description="Mondo OBO file version"),
        "mondo_file_path": Out(str, description="Local path to downloaded Mondo OBO file"),
    },
)
def download_mondo_terms(context: OpExecutionContext, validated_params: Dict[str, Any]):
    """Download Mondo OBO file from GitHub releases."""
    # In a real scenario, we would fetch the latest release URL.
    # Here we simulate downloading a specific version.
    download_url = "https://github.com/monarch-initiative/mondo/releases/download/v2023-10-18/mondo.obo"
    response = requests.get(download_url)
    response.raise_for_status()

    # Extract version from URL or headers; for simplicity, we use a placeholder.
    version = "v2023-10-18"

    # Save to temporary file
    with tempfile.NamedTemporaryFile(mode="wb", delete=False, suffix=".obo") as f:
        f.write(response.content)
        local_path = f.name

    context.log.info(f"Downloaded Mondo OBO file version {version} to {local_path}")

    # Simulate upload to S3 (in a real pipeline, use boto3 or similar)
    env = os.getenv("ENV", "dev")
    bucket = f"cqgc-{env}-app-datalake/raw/landing/mondo"
    context.log.info(f"Would upload to S3 bucket: {bucket}")

    return version, local_path


class NormalizedMondoTermsConfig(Config):
    spark_class: str = DagsterField(
        default="bio.ferlab.HPOMain",
        description="Spark main class",
    )
    spark_config: str = DagsterField(
        default="config-etl-medium",
        description="Spark configuration profile",
    )
    k8s_context: str = DagsterField(
        default="ETL",
        description="Kubernetes context",
    )
    exclude_root: str = DagsterField(
        default="MONDO:0700096",
        description="Root term to exclude",
    )


@op(
    ins={
        "mondo_version": In(str, description="Mondo OBO file version"),
        "mondo_file_path": In(str, description="Local path to downloaded Mondo OBO file"),
    },
    out={
        "processed_data_path": Out(str, description="Path to processed data"),
    },
)
def normalized_mondo_terms(
    context: OpExecutionContext,
    mondo_version: str,
    mondo_file_path: str,
    config: NormalizedMondoTermsConfig,
):
    """Normalize Mondo terms using Spark processing."""
    # Simulate running a Spark job via subprocess (in real scenario, use KubernetesPodOperator or similar)
    spark_cmd = [
        "spark-submit",
        "--class",
        config.spark_class,
        "--master",
        "k8s://https://kubernetes.default.svc",
        "--conf",
        f"spark.kubernetes.context={config.k8s_context}",
        "--conf",
        f"spark.profile={config.spark_config}",
        "--deploy-mode",
        "cluster",
        "path/to/jar.jar",
        "--input",
        mondo_file_path,
        "--exclude-root",
        config.exclude_root,
        "--version",
        mondo_version,
    ]
    context.log.info(f"Running Spark job: {' '.join(spark_cmd)}")
    # In a real pipeline, we would execute the command; here we simulate.
    # result = subprocess.run(spark_cmd, capture_output=True, text=True)
    # result.check_returncode()

    # Simulate output path
    processed_path = f"/tmp/mondo_terms_processed_{mondo_version}"
    context.log.info(f"Spark processing complete. Output at {processed_path}")
    return processed_path


class IndexMondoTermsConfig(Config):
    spark_class: str = DagsterField(
        default="bio.ferlab.clin.etl.es.Indexer",
        description="Spark main class for indexing",
    )
    spark_config: str = DagsterField(
        default="config-etl-singleton",
        description="Spark configuration profile",
    )
    index_name: str = DagsterField(
        default="mondo",
        description="Elasticsearch index name",
    )
    index_type: str = DagsterField(
        default="mondo_terms",
        description="Elasticsearch index type",
    )
    config_file: str = DagsterField(
        default="config/dev.conf",
        description="Configuration file path",
    )


@op(
    ins={
        "processed_data_path": In(str, description="Path to processed data"),
        "mondo_version": In(str, description="Mondo OBO file version"),
    },
    out={
        "index_name": Out(str, description="Name of the created Elasticsearch index"),
    },
)
def index_mondo_terms(
    context: OpExecutionContext,
    processed_data_path: str,
    mondo_version: str,
    config: IndexMondoTermsConfig,
):
    """Index normalized Mondo terms to Elasticsearch."""
    # Load template (simulated)
    template_path = file_relative_path(__file__, "mondo_terms_template.json")
    with open(template_path, "r") as f:
        template = json.load(f)
    context.log.info(f"Loaded Elasticsearch template from {template_path}")

    # Simulate running Spark indexer job
    spark_cmd = [
        "spark-submit",
        "--class",
        config.spark_class,
        "--master",
        "k8s://https://kubernetes.default.svc",
        "--conf",
        f"spark.profile={config.spark_config}",
        "--deploy-mode",
        "cluster",
        "path/to/jar.jar",
        "--input",
        processed_data_path,
        "--index-name",
        config.index_name,
        "--index-type",
        config.index_type,
        "--config",
        config.config_file,
    ]
    context.log.info(f"Running Spark indexer job: {' '.join(spark_cmd)}")
    # result = subprocess.run(spark_cmd, capture_output=True, text=True)
    # result.check_returncode()

    context.log.info(f"Indexed Mondo terms version {mondo_version} to Elasticsearch index '{config.index_name}'")
    return config.index_name


class PublishMondoConfig(Config):
    color: str = DagsterField(
        default="green",
        description="Deployment color",
    )


@op(
    ins={
        "validated_params": In(dict, description="Validated parameters"),
        "mondo_version": In(str, description="Mondo OBO file version"),
        "index_name": In(str, description="Name of the Elasticsearch index"),
    },
    out={
        "published_data_info": Out(str, description="Information about published data"),
    },
)
def publish_mondo(
    context: OpExecutionContext,
    validated_params: Dict[str, Any],
    mondo_version: str,
    index_name: str,
    config: PublishMondoConfig,
):
    """Publish indexed Mondo data."""
    color = config.color
    # Simulate publishing steps (e.g., update aliases, snapshot, etc.)
    context.log.info(f"Publishing Mondo index '{index_name}' version {mondo_version} for color {color}")
    published_info = f"Published Mondo index '{index_name}' version {mondo_version} (color: {color})"
    return published_info


@op(
    ins={
        "published_data_info": In(str, description="Information about published data"),
    },
    out={
        "notification_sent": Out(Nothing, description="Notification sent signal"),
    },
)
def slack(context: OpExecutionContext, published_data_info: str):
    """Send completion notification to Slack."""
    # Simulate sending a Slack message
    webhook_url = os.getenv("SLACK_WEBHOOK_URL", "https://hooks.slack.com/services/placeholder")
    message = {
        "text": f"Pipeline etl_import_mondo completed successfully.\n{published_data_info}",
        "channel": "#bioinformatics",
        "username": "Dagster Bot",
    }
    # In a real scenario, we would post the message.
    # response = requests.post(webhook_url, json=message)
    # response.raise_for_status()
    context.log.info(f"Slack notification sent: {message['text']}")
    # Return Nothing to indicate completion
    return


@job
def etl_import_mondo():
    """ETL pipeline for importing Mondo ontology data."""
    validated_params = params_validate()
    mondo_version, mondo_file_path = download_mondo_terms(validated_params)
    processed_data_path = normalized_mondo_terms(mondo_version, mondo_file_path)
    index_name = index_mondo_terms(processed_data_path, mondo_version)
    published_data_info = publish_mondo(validated_params, mondo_version, index_name)
    slack(published_data_info)


if __name__ == "__main__":
    result = etl_import_mondo.execute_in_process()
    if not result.success:
        raise Exception("Pipeline execution failed")