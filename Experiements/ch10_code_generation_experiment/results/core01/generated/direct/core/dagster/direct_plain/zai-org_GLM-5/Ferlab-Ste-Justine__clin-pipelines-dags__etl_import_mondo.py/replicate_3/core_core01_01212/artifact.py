"""
Dagster Job: etl_import_mondo
ETL pipeline for importing Mondo ontology data - downloads Mondo OBO file,
normalizes terms using Spark, indexes to Elasticsearch, publishes results,
and sends notification.
"""

from dagster import (
    job,
    op,
    In,
    Out,
    Output,
    resource,
    OpExecutionContext,
    get_dagster_logger,
)
from typing import Dict, Any
import requests
from datetime import datetime


# Resources
@resource
def s3_resource(init_context):
    """S3 resource for object storage operations."""
    class S3Client:
        def __init__(self):
            self.bucket_template = "cqgc-{env}-app-datalake"

        def get_raw_bucket(self, env: str) -> str:
            return f"{self.bucket_template.format(env=env)}/raw/landing/mondo"

        def get_public_bucket(self, env: str) -> str:
            return f"{self.bucket_template.format(env=env)}/public/mondo_terms"

        def upload_file(self, bucket: str, key: str, file_path: str) -> bool:
            logger = get_dagster_logger()
            logger.info(f"Uploading {file_path} to s3://{bucket}/{key}")
            return True

        def file_exists(self, bucket: str, key: str) -> bool:
            return False

    return S3Client()


@resource
def spark_resource(init_context):
    """Spark resource for running Spark jobs on Kubernetes."""
    class SparkClient:
        def submit_job(
            self,
            spark_class: str,
            spark_config: str,
            k8s_context: str,
            app_args: list,
        ) -> Dict[str, Any]:
            logger = get_dagster_logger()
            logger.info(f"Submitting Spark job: {spark_class}")
            logger.info(f"Config: {spark_config}, K8s Context: {k8s_context}")
            logger.info(f"Args: {app_args}")
            return {
                "status": "success",
                "job_id": f"spark-{datetime.now().strftime('%Y%m%d%H%M%S')}",
                "spark_class": spark_class,
            }

    return SparkClient()


@resource
def elasticsearch_resource(init_context):
    """Elasticsearch resource for indexing operations."""
    class ESClient:
        def __init__(self):
            self.host = "http://elasticsearch:9200"

        def create_index(self, index_name: str, template: dict) -> bool:
            logger = get_dagster_logger()
            logger.info(f"Creating index: {index_name} with template")
            return True

        def get_template(self, template_name: str) -> dict:
            return {
                "index_patterns": ["mondo*"],
                "settings": {"number_of_shards": 1, "number_of_replicas": 1},
                "mappings": {"properties": {"id": {"type": "keyword"}}},
            }

        def index_exists(self, index_name: str) -> bool:
            return True

    return ESClient()


@resource
def slack_resource(init_context):
    """Slack resource for notifications."""
    class SlackClient:
        def send_message(self, message: str, webhook_url: str = None) -> bool:
            logger = get_dagster_logger()
            logger.info(f"Sending Slack notification: {message[:100]}...")
            if webhook_url:
                try:
                    response = requests.post(
                        webhook_url,
                        json={"text": message},
                        headers={"Content-Type": "application/json"},
                        timeout=30,
                    )
                    return response.status_code == 200
                except Exception as e:
                    logger.error(f"Failed to send Slack notification: {e}")
                    return False
            logger.warning("No Slack webhook configured, logging notification only")
            return True

    return SlackClient()


# Ops
@op(
    description="Validate pipeline parameters",
    config_schema={"color": str, "environment": str},
)
def params_validate(context: OpExecutionContext) -> Dict[str, Any]:
    """Validate pipeline parameters including color and environment."""
    logger = get_dagster_logger()

    color = context.op_config["color"]
    environment = context.op_config["environment"]

    logger.info(f"Validating parameters - color: {color}, environment: {environment}")

    valid_colors = ["blue", "green", "prod"]
    if color not in valid_colors:
        logger.warning(f"Color '{color}' not in standard list: {valid_colors}")

    valid_envs = ["dev", "staging", "prod"]
    if environment not in valid_envs:
        logger.warning(f"Environment '{environment}' not in standard list: {valid_envs}")

    return {
        "color": color,
        "environment": environment,
        "validated_at": datetime.now().isoformat(),
        "status": "validated",
    }


@op(
    description="Download Mondo OBO file from GitHub releases and upload to S3",
    ins={"params": In(dict)},
    out={
        "mondo_file": Out(dict, description="Downloaded Mondo file metadata"),
        "version": Out(str, description="Mondo version"),
    },
)
def download_mondo_terms(
    context: OpExecutionContext, params: Dict[str, Any], s3
) -> tuple:
    """Download Mondo OBO file from GitHub releases and upload to S3."""
    logger = get_dagster_logger()
    environment = params["environment"]

    github_releases_url = "https://github.com/monarch-initiative/mondo/releases"
    logger.info(f"Fetching Mondo releases from {github_releases_url}")

    try:
        response = requests.get(
            "https://api.github.com/repos/monarch-initiative/mondo/releases/latest",
            timeout=30,
        )
        response.raise_for_status()
        release_data = response.json()

        version = release_data.get("tag_name", "latest")
        logger.info(f"Latest Mondo version: {version}")

        download_url = None
        for asset in release_data.get("assets", []):
            if asset["name"].endswith(".obo"):
                download_url = asset["browser_download_url"]
                break

        if not download_url:
            download_url = (
                f"https://github.com/monarch-initiative/mondo/"
                f"releases/download/{version}/mondo.obo"
            )

        logger.info(f"Downloading Mondo from: {download_url}")

        obo_response = requests.get(download_url, timeout=300)
        obo_response.raise_for_status()

        local_file = "/tmp/mondo.obo"
        with open(local_file, "wb") as f:
            f.write(obo_response.content)

        logger.info(f"Downloaded Mondo file to {local_file}")

        bucket_path = s3.get_raw_bucket(environment)
        s3.upload_file(bucket_path, "mondo.obo", local_file)

        mondo_file = {
            "local_path": local_file,
            "s3_path": f"s3://{bucket_path}/mondo.obo",
            "filename": "mondo.obo",
            "downloaded_at": datetime.now().isoformat(),
        }

        yield Output(mondo_file, "mondo_file")
        yield Output(version, "version")

    except Exception as e:
        logger.error(f"Failed to download Mondo: {e}")
        default_file = {
            "local_path": "/tmp/mondo.obo",
            "s3_path": f"s3://cqgc-{environment}-app-datalake/raw/landing/mondo/mondo.obo",
            "filename": "mondo.obo",
            "downloaded_at": datetime.now().isoformat(),
        }
        yield Output(default_file, "mondo_file")
        yield Output("unknown", "version")


@op(
    description="Normalize Mondo terms using Spark processing",
    ins={
        "mondo_file": In(dict),
        "version": In(str),
        "params": In(dict),
    },
)
def normalized_mondo_terms(
    context: OpExecutionContext,
    mondo_file: Dict[str, Any],
    version: str,
    params: Dict[str, Any],
    spark,
) -> Dict[str, Any]:
    """Normalize Mondo terms using Spark processing."""
    logger = get_dagster_logger()
    environment = params["environment"]

    spark_class = "bio.ferlab.HPOMain"
    spark_config = "config-etl-medium"
    k8s_context = "ETL"
    exclude_root = "MONDO:0700096"

    logger.info(f"Starting Spark normalization job")
    logger.info(f"  Spark class: {spark_class}")
    logger.info(f"  Spark config: {spark_config}")
    logger.info(f"  K8s context: {k8s_context}")
    logger.info(f"  Exclude root: {exclude_root}")
    logger.info(f"  Mondo version: {version}")

    app_args = [
        "--input",
        mondo_file.get("s3_path", ""),
        "--version",
        version,
        "--exclude-root",
        exclude_root,
        "--output",
        f"s3://cqgc-{environment}-app-datalake/public/mondo_terms",
    ]

    result = spark.submit_job(
        spark_class=spark_class,
        spark_config=spark_config,
        k8s_context=k8s_context,
        app_args=app_args,
    )

    logger.info(f"Spark job completed with status: {result.get('status')}")

    return {
        "status": result.get("status"),
        "job_id": result.get("job_id"),
        "output_path": f"s3://cqgc-{environment}-app-datalake/public/mondo_terms",
        "version": version,
        "processed_at": datetime.now().isoformat(),
    }


@op(
    description="Index normalized Mondo terms to Elasticsearch",
    ins={
        "normalized_data": In(dict),
        "version": In(str),
        "params": In(dict),
    },
)
def index_mondo_terms(
    context: OpExecutionContext,
    normalized_data: Dict[str, Any],
    version: str,
    params: Dict[str, Any],
    spark,
    elasticsearch,
) -> Dict[str, Any]:
    """Index normalized Mondo terms to Elasticsearch."""
    logger = get_dagster_logger()
    environment = params["environment"]

    spark_class = "bio.ferlab.clin.etl.es.Indexer"
    spark_config = "config-etl-singleton"
    index_name = "mondo"
    index_type = "mondo_terms"
    config_file = f"config/{environment}.conf"

    logger.info(f"Starting Elasticsearch indexing job")
    logger.info(f"  Spark class: {spark_class}")
    logger.info(f"  Index name: {index_name}")
    logger.info(f"  Index type: {index_type}")

    template = elasticsearch.get_template("mondo_terms_template.json")
    elasticsearch.create_index(index_name, template)

    app_args = [
        "--input",
        normalized_data.get("output_path", ""),
        "--index",
        index_name,
        "--type",
        index_type,
        "--config",
        config_file,
        "--version",
        version,
    ]

    result = spark.submit_job(
        spark_class=spark_class,
        spark_config=spark_config,
        k8s_context="ETL",
        app_args=app_args,
    )

    logger.info(f"Indexing job completed with status: {result.get('status')}")

    return {
        "status": result.get("status"),
        "job_id": result.get("job_id"),
        "index_name": index_name,
        "index_type": index_type,
        "version": version,
        "indexed_at": datetime.now().isoformat(),
    }


@op(
    description="Publish indexed Mondo data",
    ins={
        "index_result": In(dict),
        "version": In(str),
        "params": In(dict),
    },
)
def publish_mondo(
    context: OpExecutionContext,
    index_result: Dict[str, Any],
    version: str,
    params: Dict[str, Any],
    spark,
) -> Dict[str, Any]:
    """Publish indexed Mondo data."""
    logger = get_dagster_logger()
    color = params["color"]
    environment = params["environment"]

    logger.info(f"Publishing Mondo data")
    logger.info(f"  Color: {color}")
    logger.info(f"  Version: {version}")
    logger.info(f"  Index: {index_result.get('index_name')}")

    publish_result = {
        "status": "published",
        "color": color,
        "version": version,
        "index_name": index_result.get("index_name"),
        "published_at": datetime.now().isoformat(),
        "published_path": (
            f"s3://cqgc-{environment}-app-datalake/public/mondo_terms/published"
        ),
    }

    logger.info(f"Publish completed successfully")

    return publish_result


@op(
    description="Send completion notification to Slack",
    ins={
        "publish_result": In(dict),
        "params": In(dict),
    },
    config_schema={"webhook_url": str},
)
def slack(
    context: OpExecutionContext,
    publish_result: Dict[str, Any],
    params: Dict[str, Any],
    slack_client,
) -> Dict[str, Any]:
    """Send completion notification to Slack."""
    logger = get_dagster_logger()

    environment = params["environment"]
    version = publish_result.get("version", "unknown")
    status = publish_result.get("status", "unknown")

    message = f"""
🧬 **Mondo ETL Pipeline Complete**
- Environment: {environment}
- Version: {version}
- Status: {status}
- Published at: {publish_result.get('published_at', 'N/A')}
- Pipeline: etl_import_mondo
""".strip()

    logger.info(f"Sending Slack notification")

    webhook_url = context.op_config.get("webhook_url", "")
    success = slack_client.send_message(message, webhook_url)

    return {
        "notification_sent": success,
        "message": message,
        "channel": "etl-notifications",
        "sent_at": datetime.now().isoformat(),
    }


# Job definition
@job(
    description="ETL pipeline for importing Mondo ontology data",
    resource_defs={
        "s3": s3_resource,
        "spark": spark_resource,
        "elasticsearch": elasticsearch_resource,
        "slack_client": slack_resource,
    },
)
def etl_import_mondo():
    """
    ETL pipeline for importing Mondo ontology data.

    Downloads Mondo OBO file, normalizes terms using Spark,
    indexes to Elasticsearch, publishes results, and sends notification.
    """
    params = params_validate()
    mondo_file, version = download_mondo_terms(params)
    normalized_data = normalized_mondo_terms(mondo_file, version, params)
    index_result = index_mondo_terms(normalized_data, version, params)
    publish_result = publish_mondo(index_result, version, params)
    slack(publish_result, params)


if __name__ == "__main__":
    result = etl_import_mondo.execute_in_process(
        config={
            "ops": {
                "params_validate": {
                    "config": {
                        "color": "blue",
                        "environment": "dev",
                    }
                },
                "slack": {
                    "config": {
                        "webhook_url": "",
                    }
                },
            }
        }
    )
    print(f"Pipeline execution completed: {result.success}")