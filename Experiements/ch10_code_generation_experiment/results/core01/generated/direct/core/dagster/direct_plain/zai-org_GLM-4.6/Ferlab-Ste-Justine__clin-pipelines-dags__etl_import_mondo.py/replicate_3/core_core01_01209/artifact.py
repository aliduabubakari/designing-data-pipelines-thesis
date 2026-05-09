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
    required_resource_keys={"config"},
)
def params_validate(context: OpExecutionContext) -> Dict[str, Any]:
    """Validate pipeline parameters"""
    config = context.resources.config
    color = config.get("color", "blue")
    
    if not color:
        raise ValueError("Color parameter is required")
    
    context.log.info(f"Parameters validated successfully. Color: {color}")
    return {"color": color}


@op(
    out=Out(dict),
    required_resource_keys={"s3"},
)
def download_mondo_terms(context: OpExecutionContext) -> Dict[str, Any]:
    """Download Mondo OBO file from GitHub releases and upload to S3"""
    # Get latest release from GitHub
    api_url = "https://api.github.com/repos/monarch-initiative/mondo/releases/latest"
    response = requests.get(api_url)
    response.raise_for_status()
    release_data = response.json()
    
    # Find OBO file in release assets
    obo_asset = None
    for asset in release_data.get("assets", []):
        if asset["name"].endswith(".obo"):
            obo_asset = asset
            break
    
    if not obo_asset:
        raise ValueError("No OBO file found in latest release")
    
    # Download the file
    download_url = obo_asset["browser_download_url"]
    obo_response = requests.get(download_url)
    obo_response.raise_for_status()
    
    # Save locally temporarily
    local_path = "mondo.obo"
    with open(local_path, "wb") as f:
        f.write(obo_response.content)
    
    # Upload to S3 (simulated)
    s3_path = f"cqgc-prod-app-datalake/raw/landing/mondo/mondo.obo"
    context.log.info(f"Uploading {local_path} to s3://{s3_path}")
    
    # In real implementation, use S3 resource to upload
    # context.resources.s3.upload_file(local_path, s3_path)
    
    # Clean up local file
    os.remove(local_path)
    
    version = release_data["tag_name"]
    
    context.log_event(
        AssetMaterialization(
            asset_key="mondo_obo_file",
            description="Downloaded Mondo OBO file",
            metadata={
                "version": version,
                "size_bytes": len(obo_response.content),
                "s3_path": s3_path,
            },
        )
    )
    
    return {
        "version": version,
        "s3_path": s3_path,
        "download_url": download_url,
    }


@op(
    out=Out(dict),
    required_resource_keys={"spark"},
)
def normalized_mondo_terms(context: OpExecutionContext, mondo_data: Dict[str, Any]) -> Dict[str, Any]:
    """Normalize Mondo terms using Spark processing"""
    version = mondo_data["version"]
    s3_path = mondo_data["s3_path"]
    
    # Simulate Spark job execution
    spark_command = [
        "spark-submit",
        "--class", "bio.ferlab.HPOMain",
        "--master", "k8s://https://kubernetes.default.svc",
        "--conf", "spark.kubernetes.context=ETL",
        "--conf", "spark.kubernetes.namespace=etl",
        "--conf", "spark.executor.memory=4g",
        "--conf", "spark.driver.memory=2g",
        "--conf", f"spark.app.name=normalize-mondo-{version}",
        "job.jar",
        "--input", s3_path,
        "--output", "cqgc-prod-app-datalake/public/mondo_terms",
        "--exclude-root", "MONDO:0700096",
    ]
    
    context.log.info(f"Running Spark job: {' '.join(spark_command)}")
    
    # In real implementation, use Spark resource
    # result = context.resources.spark.submit_job(spark_command)
    
    # Simulate execution
    result = {"status": "success", "job_id": f"spark-job-{version}"}
    
    output_path = f"cqgc-prod-app-datalake/public/mondo_terms/{version}"
    
    context.log_event(
        AssetMaterialization(
            asset_key="normalized_mondo_terms",
            description="Normalized Mondo terms using Spark",
            metadata={
                "version": version,
                "output_path": output_path,
                "spark_job_id": result["job_id"],
            },
        )
    )
    
    return {
        "version": version,
        "output_path": output_path,
        "spark_job_id": result["job_id"],
    }


@op(
    out=Out(dict),
    required_resource_keys={"elasticsearch", "spark"},
)
def index_mondo_terms(context: OpExecutionContext, normalized_data: Dict[str, Any], mondo_data: Dict[str, Any]) -> Dict[str, Any]:
    """Index normalized Mondo terms to Elasticsearch"""
    version = normalized_data["version"]
    input_path = normalized_data["output_path"]
    
    # Load Elasticsearch template
    template_path = "mondo_terms_template.json"
    template = {
        "mappings": {
            "properties": {
                "id": {"type": "keyword"},
                "name": {"type": "text"},
                "definition": {"type": "text"},
                "synonyms": {"type": "keyword"},
            }
        }
    }
    
    # Simulate Spark job for indexing
    spark_command = [
        "spark-submit",
        "--class", "bio.ferlab.clin.etl.es.Indexer",
        "--master", "k8s://https://kubernetes.default.svc",
        "--conf", "spark.kubernetes.context=ETL",
        "--conf", "spark.kubernetes.namespace=etl",
        "--conf", "spark.executor.memory=2g",
        "--conf", "spark.driver.memory=1g",
        "--conf", f"spark.app.name=index-mondo-{version}",
        "job.jar",
        "--input", input_path,
        "--index-name", "mondo",
        "--index-type", "mondo_terms",
        "--config-file", "config/prod.conf",
    ]
    
    context.log.info(f"Running Spark indexing job: {' '.join(spark_command)}")
    
    # In real implementation:
    # 1. Create index with template using Elasticsearch resource
    # context.resources.elasticsearch.create_index("mondo", template)
    # 2. Run Spark job
    # result = context.resources.spark.submit_job(spark_command)
    
    result = {"status": "success", "job_id": f"spark-index-{version}"}
    
    context.log_event(
        AssetMaterialization(
            asset_key="mondo_elasticsearch_index",
            description="Indexed Mondo terms to Elasticsearch",
            metadata={
                "version": version,
                "index_name": "mondo",
                "spark_job_id": result["job_id"],
            },
        )
    )
    
    return {
        "version": version,
        "index_name": "mondo",
        "spark_job_id": result["job_id"],
    }


@op(
    out=Out(dict),
    required_resource_keys={"spark"},
)
def publish_mondo(context: OpExecutionContext, index_data: Dict[str, Any], params: Dict[str, Any]) -> Dict[str, Any]:
    """Publish indexed Mondo data"""
    version = index_data["version"]
    index_name = index_data["index_name"]
    color = params["color"]
    
    # Simulate Spark job for publishing
    spark_command = [
        "spark-submit",
        "--class", "bio.ferlab.clin.etl.Publisher",
        "--master", "k8s://https://kubernetes.default.svc",
        "--conf", "spark.kubernetes.context=ETL",
        "--conf", "spark.kubernetes.namespace=etl",
        "--conf", "spark.executor.memory=1g",
        "--conf", "spark.driver.memory=1g",
        "--conf", f"spark.app.name=publish-mondo-{version}",
        "job.jar",
        "--index-name", index_name,
        "--color", color,
    ]
    
    context.log.info(f"Running Spark publish job: {' '.join(spark_command)}")
    
    # In real implementation:
    # result = context.resources.spark.submit_job(spark_command)
    
    result = {"status": "success", "job_id": f"spark-publish-{version}"}
    
    context.log_event(
        AssetMaterialization(
            asset_key="published_mondo_index",
            description="Published Mondo index",
            metadata={
                "version": version,
                "index_name": index_name,
                "color": color,
                "spark_job_id": result["job_id"],
            },
        )
    )
    
    return {
        "version": version,
        "index_name": index_name,
        "color": color,
        "published": True,
    }


@op(required_resource_keys={"slack"})
def slack(context: OpExecutionContext, publish_data: Dict[str, Any]) -> None:
    """Send completion notification to Slack"""
    version = publish_data["version"]
    index_name = publish_data["index_name"]
    color = publish_data["color"]
    
    message = (
        f"✅ Mondo ETL pipeline completed successfully!\n"
        f"Version: {version}\n"
        f"Index: {index_name}\n"
        f"Color: {color}"
    )
    
    context.log.info(f"Sending Slack notification: {message}")
    
    # In real implementation:
    # context.resources.slack.send_message(message)
    
    context.log.info("Slack notification sent")


@job(
    resource_defs={
        "config": configured(lambda: {"color": "blue"})(),
        "s3": configured(lambda: {})(),
        "spark": configured(lambda: {})(),
        "elasticsearch": configured(lambda: {})(),
        "slack": configured(lambda: {})(),
    }
)
def etl_import_mondo():
    """ETL pipeline for importing Mondo ontology data"""
    params = params_validate()
    mondo_data = download_mondo_terms()
    normalized_data = normalized_mondo_terms(mondo_data)
    index_data = index_mondo_terms(normalized_data, mondo_data)
    publish_data = publish_mondo(index_data, params)
    slack(publish_data)


if __name__ == "__main__":
    etl_import_mondo.execute_in_process()