import os
import json
import requests
import subprocess
from typing import Dict, Any

from dagster import (
    op,
    job,
    In,
    Out,
    OpExecutionContext,
    configured,
    AssetMaterialization,
    MetadataValue,
)


@op(
    out=Out(dict),
    required_resource_keys={"env"},
)
def params_validate(context: OpExecutionContext) -> Dict[str, Any]:
    """Validate pipeline parameters."""
    color = context.op_config.get("color", "blue")
    context.log.info(f"Validating parameters with color: {color}")
    
    if not color:
        raise ValueError("Color parameter is required")
    
    return {"color": color}


@op(
    out=Out(dict),
    required_resource_keys={"env"},
)
def download_mondo_terms(context: OpExecutionContext) -> Dict[str, Any]:
    """Download Mondo OBO file from GitHub releases and upload to S3."""
    env = context.resources.env
    github_api_url = "https://api.github.com/repos/monarch-initiative/mondo/releases/latest"
    
    context.log.info("Fetching latest Mondo release from GitHub")
    response = requests.get(github_api_url)
    response.raise_for_status()
    
    release_data = response.json()
    version = release_data["tag_name"]
    
    # Find the OBO file in the release assets
    obo_url = None
    for asset in release_data["assets"]:
        if asset["name"].endswith(".obo"):
            obo_url = asset["browser_download_url"]
            break
    
    if not obo_url:
        raise ValueError("No OBO file found in the latest release")
    
    # Download the file
    context.log.info(f"Downloading Mondo OBO file from {obo_url}")
    obo_response = requests.get(obo_url)
    obo_response.raise_for_status()
    
    # Save to local file
    local_path = "mondo.obo"
    with open(local_path, "wb") as f:
        f.write(obo_response.content)
    
    # Upload to S3 (simulated with local storage)
    s3_path = f"cqgc-{env}-app-datalake/raw/landing/mondo/mondo.obo"
    context.log.info(f"Uploading to S3: {s3_path}")
    
    # In a real implementation, you would use boto3 to upload to S3
    # For now, we'll just log the action
    
    context.log_event(
        AssetMaterialization(
            asset_key="mondo_obo_file",
            description="Downloaded Mondo OBO file",
            metadata={
                "version": version,
                "source_url": obo_url,
                "s3_path": s3_path,
                "file_size": len(obo_response.content),
            },
        )
    )
    
    return {
        "local_path": local_path,
        "version": version,
        "s3_path": s3_path,
    }


@op(
    out=Out(dict),
    required_resource_keys={"env"},
)
def normalized_mondo_terms(context: OpExecutionContext, mondo_data: Dict[str, Any]) -> Dict[str, Any]:
    """Normalize Mondo terms using Spark processing."""
    env = context.resources.env
    version = mondo_data["version"]
    
    context.log.info("Starting Spark job to normalize Mondo terms")
    
    # Build Spark command
    spark_cmd = [
        "spark-submit",
        "--class", "bio.ferlab.HPOMain",
        "--master", "k8s://https://kubernetes.default.svc",
        "--conf", f"spark.kubernetes.context=ETL",
        "--conf", "spark.kubernetes.namespace=etl",
        "--conf", "spark.kubernetes.container.image=ferlab/spark-etl:latest",
        "--conf", "spark.kubernetes.driver.request.cores=1",
        "--conf", "spark.kubernetes.executor.request.cores=2",
        "--conf", "spark.kubernetes.executor.memory=4g",
        "--conf", "spark.kubernetes.driver.memory=2g",
        "--conf", "spark.kubernetes.authenticate.driver.serviceAccountName=spark",
        "--conf", "spark.hadoop.fs.s3a.aws.credentials.provider=com.amazonaws.auth.DefaultAWSCredentialsProviderChain",
        "--conf", f"spark.app.name=normalize-mondo-{version}",
        "local:///opt/spark/jars/etl.jar",
        "--input", mondo_data["s3_path"],
        "--output", f"cqgc-{env}-app-datalake/public/mondo_terms",
        "--exclude-root", "MONDO:0700096",
        "--version", version,
    ]
    
    context.log.info(f"Executing Spark command: {' '.join(spark_cmd)}")
    
    # Execute Spark job
    result = subprocess.run(spark_cmd, capture_output=True, text=True)
    
    if result.returncode != 0:
        context.log.error(f"Spark job failed: {result.stderr}")
        raise RuntimeError(f"Spark job failed with return code {result.returncode}")
    
    output_path = f"cqgc-{env}-app-datalake/public/mondo_terms"
    
    context.log_event(
        AssetMaterialization(
            asset_key="normalized_mondo_terms",
            description="Normalized Mondo terms using Spark",
            metadata={
                "version": version,
                "output_path": output_path,
                "spark_class": "bio.ferlab.HPOMain",
                "exclude_root": "MONDO:0700096",
            },
        )
    )
    
    return {
        "output_path": output_path,
        "version": version,
    }


@op(
    out=Out(dict),
    required_resource_keys={"env"},
)
def index_mondo_terms(context: OpExecutionContext, normalized_data: Dict[str, Any]) -> Dict[str, Any]:
    """Index normalized Mondo terms to Elasticsearch."""
    env = context.resources.env
    version = normalized_data["version"]
    
    context.log.info("Starting Spark job to index Mondo terms to Elasticsearch")
    
    # Load Elasticsearch template
    template_path = "mondo_terms_template.json"
    template_config = {
        "mappings": {
            "properties": {
                "id": {"type": "keyword"},
                "name": {"type": "text"},
                "definition": {"type": "text"},
                "synonyms": {"type": "keyword"},
                "parents": {"type": "keyword"},
                "version": {"type": "keyword"},
            }
        }
    }
    
    # Build Spark command for indexing
    spark_cmd = [
        "spark-submit",
        "--class", "bio.ferlab.clin.etl.es.Indexer",
        "--master", "k8s://https://kubernetes.default.svc",
        "--conf", "spark.kubernetes.context=ETL",
        "--conf", "spark.kubernetes.namespace=etl",
        "--conf", "spark.kubernetes.container.image=ferlab/spark-etl:latest",
        "--conf", "spark.kubernetes.driver.request.cores=1",
        "--conf", "spark.kubernetes.executor.request.cores=1",
        "--conf", "spark.kubernetes.executor.memory=2g",
        "--conf", "spark.kubernetes.driver.memory=1g",
        "--conf", "spark.kubernetes.authenticate.driver.serviceAccountName=spark",
        "--conf", "spark.hadoop.fs.s3a.aws.credentials.provider=com.amazonaws.auth.DefaultAWSCredentialsProviderChain",
        "--conf", f"spark.app.name=index-mondo-{version}",
        "local:///opt/spark/jars/etl.jar",
        "--input", normalized_data["output_path"],
        "--index-name", "mondo",
        "--index-type", "mondo_terms",
        "--config-file", f"config/{env}.conf",
        "--template", json.dumps(template_config),
    ]
    
    context.log.info(f"Executing Spark indexing command: {' '.join(spark_cmd)}")
    
    # Execute Spark job
    result = subprocess.run(spark_cmd, capture_output=True, text=True)
    
    if result.returncode != 0:
        context.log.error(f"Spark indexing job failed: {result.stderr}")
        raise RuntimeError(f"Spark indexing job failed with return code {result.returncode}")
    
    context.log_event(
        AssetMaterialization(
            asset_key="mondo_elasticsearch_index",
            description="Indexed Mondo terms to Elasticsearch",
            metadata={
                "version": version,
                "index_name": "mondo",
                "index_type": "mondo_terms",
                "spark_class": "bio.ferlab.clin.etl.es.Indexer",
            },
        )
    )
    
    return {
        "index_name": "mondo",
        "version": version,
    }


@op(
    out=Out(dict),
    required_resource_keys={"env"},
)
def publish_mondo(context: OpExecutionContext, index_data: Dict[str, Any], params: Dict[str, Any]) -> Dict[str, Any]:
    """Publish indexed Mondo data."""
    env = context.resources.env
    version = index_data["version"]
    color = params["color"]
    
    context.log.info(f"Publishing Mondo index with color: {color}")
    
    # Build Spark command for publishing
    spark_cmd = [
        "spark-submit",
        "--class", "bio.ferlab.clin.etl.Publisher",
        "--master", "k8s://https://kubernetes.default.svc",
        "--conf", "spark.kubernetes.context=ETL",
        "--conf", "spark.kubernetes.namespace=etl",
        "--conf", "spark.kubernetes.container.image=ferlab/spark-etl:latest",
        "--conf", "spark.kubernetes.driver.request.cores=1",
        "--conf", "spark.kubernetes.executor.request.cores=1",
        "--conf", "spark.kubernetes.executor.memory=2g",
        "--conf", "spark.kubernetes.driver.memory=1g",
        "--conf", "spark.kubernetes.authenticate.driver.serviceAccountName=spark",
        "--conf", f"spark.app.name=publish-mondo-{version}",
        "local:///opt/spark/jars/etl.jar",
        "--index-name", index_data["index_name"],
        "--version", version,
        "--color", color,
    ]
    
    context.log.info(f"Executing Spark publish command: {' '.join(spark_cmd)}")
    
    # Execute Spark job
    result = subprocess.run(spark_cmd, capture_output=True, text=True)
    
    if result.returncode != 0:
        context.log.error(f"Spark publish job failed: {result.stderr}")
        raise RuntimeError(f"Spark publish job failed with return code {result.returncode}")
    
    context.log_event(
        AssetMaterialization(
            asset_key="published_mondo_index",
            description="Published Mondo index",
            metadata={
                "version": version,
                "index_name": index_data["index_name"],
                "color": color,
                "publish_status": "completed",
            },
        )
    )
    
    return {
        "published_index": index_data["index_name"],
        "version": version,
        "color": color,
    }


@op(
    required_resource_keys={"env"},
)
def slack(context: OpExecutionContext, publish_data: Dict[str, Any]) -> None:
    """Send completion notification to Slack."""
    env = context.resources.env
    version = publish_data["version"]
    color = publish_data["color"]
    
    message = f"✅ Mondo ETL pipeline completed successfully!\n" \
              f"Environment: {env}\n" \
              f"Version: {version}\n" \
              f"Color: {color}\n" \
              f"Index: {publish_data['published_index']}"
    
    context.log.info("Sending Slack notification")
    context.log.info(f"Message: {message}")
    
    # In a real implementation, you would send to Slack webhook
    # For now, we'll just log the message
    webhook_url = os.getenv("SLACK_WEBHOOK_URL")
    if webhook_url:
        slack_payload = {"text": message}
        response = requests.post(webhook_url, json=slack_payload)
        response.raise_for_status()
        context.log.info("Slack notification sent successfully")
    else:
        context.log.warning("SLACK_WEBHOOK_URL not set, skipping Slack notification")


@job(
    resource_defs={"env": configured(str)({"name": "dev"})},
)
def etl_import_mondo():
    """ETL pipeline for importing Mondo ontology data."""
    params = params_validate()
    mondo_data = download_mondo_terms()
    normalized_data = normalized_mondo_terms(mondo_data)
    index_data = index_mondo_terms(normalized_data)
    publish_data = publish_mondo(index_data, params)
    slack(publish_data)


if __name__ == "__main__":
    etl_import_mondo.execute_in_process(
        run_config={
            "ops": {
                "params_validate": {
                    "config": {
                        "color": "blue"
                    }
                }
            }
        }
    )