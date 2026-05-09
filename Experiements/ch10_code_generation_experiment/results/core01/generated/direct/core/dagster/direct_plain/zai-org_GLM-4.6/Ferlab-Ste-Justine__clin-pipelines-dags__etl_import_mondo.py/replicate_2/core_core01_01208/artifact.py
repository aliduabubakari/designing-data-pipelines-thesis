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


@op
def params_validate(context: OpExecutionContext, color: str) -> str:
    """Validate pipeline parameters."""
    if not color:
        raise ValueError("Color parameter is required")
    context.log.info(f"Parameters validated successfully. Color: {color}")
    return color


@op
def download_mondo_terms(context: OpExecutionContext) -> Dict[str, Any]:
    """Download Mondo OBO file from GitHub releases."""
    github_api_url = "https://api.github.com/repos/monarch-initiative/mondo/releases/latest"
    
    try:
        response = requests.get(github_api_url)
        response.raise_for_status()
        release_data = response.json()
        
        # Find the OBO file in the release assets
        obo_asset = None
        for asset in release_data.get("assets", []):
            if asset.get("name", "").endswith(".obo"):
                obo_asset = asset
                break
        
        if not obo_asset:
            raise ValueError("No OBO file found in the latest release")
        
        # Download the OBO file
        obo_url = obo_asset["browser_download_url"]
        obo_response = requests.get(obo_url)
        obo_response.raise_for_status()
        
        # Save the file locally
        obo_filename = "mondo.obo"
        with open(obo_filename, "wb") as f:
            f.write(obo_response.content)
        
        # Extract version from tag
        version = release_data["tag_name"]
        
        context.log.info(f"Downloaded Mondo OBO file version {version}")
        
        # Yield asset materialization
        context.log_event(
            AssetMaterialization(
                asset_key="mondo_obo_file",
                description="Downloaded Mondo OBO file",
                metadata={
                    "version": version,
                    "file_size": len(obo_response.content),
                    "download_url": obo_url,
                },
            )
        )
        
        return {
            "file_path": obo_filename,
            "version": version,
            "metadata": {
                "source_url": obo_url,
                "file_size": len(obo_response.content),
            },
        }
    except Exception as e:
        context.log.error(f"Failed to download Mondo terms: {str(e)}")
        raise


@op
def normalized_mondo_terms(
    context: OpExecutionContext, mondo_data: Dict[str, Any]
) -> Dict[str, Any]:
    """Normalize Mondo terms using Spark processing."""
    try:
        # Prepare Spark job command
        spark_class = "bio.ferlab.HPOMain"
        spark_config = "config-etl-medium"
        k8s_context = "ETL"
        exclude_root = "MONDO:0700096"
        
        # Build container command for Spark job
        cmd = [
            "spark-submit",
            "--master",
            "k8s://https://kubernetes.default.svc",
            "--conf",
            f"spark.kubernetes.context={k8s_context}",
            "--conf",
            f"spark.kubernetes.container.image=ferlab/spark:{spark_config}",
            "--class",
            spark_class,
            "--",
            "--input",
            mondo_data["file_path"],
            "--exclude-root",
            exclude_root,
            "--output",
            "s3://cqgc-prod-app-datalake/public/mondo_terms",
            "--version",
            mondo_data["version"],
        ]
        
        context.log.info(f"Running Spark job: {' '.join(cmd)}")
        
        # Execute the Spark job
        result = subprocess.run(cmd, capture_output=True, text=True, check=True)
        
        context.log.info("Spark job completed successfully")
        context.log.info(f"Spark output: {result.stdout}")
        
        processed_data = {
            "output_path": "s3://cqgc-prod-app-datalake/public/mondo_terms",
            "version": mondo_data["version"],
            "spark_class": spark_class,
        }
        
        # Yield asset materialization
        context.log_event(
            AssetMaterialization(
                asset_key="normalized_mondo_terms",
                description="Normalized Mondo terms using Spark",
                metadata={
                    "output_path": processed_data["output_path"],
                    "version": processed_data["version"],
                    "spark_class": processed_data["spark_class"],
                },
            )
        )
        
        return processed_data
    except subprocess.CalledProcessError as e:
        context.log.error(f"Spark job failed: {e.stderr}")
        raise
    except Exception as e:
        context.log.error(f"Failed to normalize Mondo terms: {str(e)}")
        raise


@op
def index_mondo_terms(
    context: OpExecutionContext, normalized_data: Dict[str, Any]
) -> Dict[str, Any]:
    """Index normalized Mondo terms to Elasticsearch."""
    try:
        # Prepare Spark job command for indexing
        spark_class = "bio.ferlab.clin.etl.es.Indexer"
        spark_config = "config-etl-singleton"
        index_name = "mondo"
        index_type = "mondo_terms"
        config_file = "config/prod.conf"
        
        # Build container command for Spark indexing job
        cmd = [
            "spark-submit",
            "--master",
            "k8s://https://kubernetes.default.svc",
            "--conf",
            "spark.kubernetes.context=ETL",
            "--conf",
            f"spark.kubernetes.container.image=ferlab/spark:{spark_config}",
            "--class",
            spark_class,
            "--",
            "--input",
            normalized_data["output_path"],
            "--index-name",
            index_name,
            "--index-type",
            index_type,
            "--config-file",
            config_file,
            "--template",
            "mondo_terms_template.json",
            "--version",
            normalized_data["version"],
        ]
        
        context.log.info(f"Running Elasticsearch indexing job: {' '.join(cmd)}")
        
        # Execute the Spark job
        result = subprocess.run(cmd, capture_output=True, text=True, check=True)
        
        context.log.info("Elasticsearch indexing completed successfully")
        context.log.info(f"Indexing output: {result.stdout}")
        
        index_data = {
            "index_name": index_name,
            "index_type": index_type,
            "version": normalized_data["version"],
            "spark_class": spark_class,
        }
        
        # Yield asset materialization
        context.log_event(
            AssetMaterialization(
                asset_key="mondo_elasticsearch_index",
                description="Indexed Mondo terms to Elasticsearch",
                metadata={
                    "index_name": index_data["index_name"],
                    "index_type": index_data["index_type"],
                    "version": index_data["version"],
                },
            )
        )
        
        return index_data
    except subprocess.CalledProcessError as e:
        context.log.error(f"Elasticsearch indexing failed: {e.stderr}")
        raise
    except Exception as e:
        context.log.error(f"Failed to index Mondo terms: {str(e)}")
        raise


@op
def publish_mondo(
    context: OpExecutionContext, index_data: Dict[str, Any], color: str
) -> Dict[str, Any]:
    """Publish indexed Mondo data."""
    try:
        # Prepare Spark job command for publishing
        spark_class = "bio.ferlab.clin.etl.es.Publisher"
        spark_config = "config-etl-singleton"
        
        # Build container command for Spark publishing job
        cmd = [
            "spark-submit",
            "--master",
            "k8s://https://kubernetes.default.svc",
            "--conf",
            "spark.kubernetes.context=ETL",
            "--conf",
            f"spark.kubernetes.container.image=ferlab/spark:{spark_config}",
            "--class",
            spark_class,
            "--",
            "--index-name",
            index_data["index_name"],
            "--color",
            color,
            "--version",
            index_data["version"],
        ]
        
        context.log.info(f"Running Mondo publishing job: {' '.join(cmd)}")
        
        # Execute the Spark job
        result = subprocess.run(cmd, capture_output=True, text=True, check=True)
        
        context.log.info("Mondo publishing completed successfully")
        context.log.info(f"Publishing output: {result.stdout}")
        
        published_data = {
            "published_index": index_data["index_name"],
            "color": color,
            "version": index_data["version"],
            "status": "published",
        }
        
        # Yield asset materialization
        context.log_event(
            AssetMaterialization(
                asset_key="published_mondo_index",
                description="Published Mondo index",
                metadata={
                    "index_name": published_data["published_index"],
                    "color": published_data["color"],
                    "version": published_data["version"],
                    "status": published_data["status"],
                },
            )
        )
        
        return published_data
    except subprocess.CalledProcessError as e:
        context.log.error(f"Mondo publishing failed: {e.stderr}")
        raise
    except Exception as e:
        context.log.error(f"Failed to publish Mondo data: {str(e)}")
        raise


@op
def slack(context: OpExecutionContext, published_data: Dict[str, Any]) -> None:
    """Send completion notification to Slack."""
    try:
        # Prepare Slack message
        message = (
            f"✅ Mondo ETL Pipeline Completed Successfully\n"
            f"Index: {published_data['published_index']}\n"
            f"Version: {published_data['version']}\n"
            f"Color: {published_data['color']}\n"
            f"Status: {published_data['status']}"
        )
        
        # In a real implementation, you would use a Slack webhook or API
        # For this example, we'll just log the message
        context.log.info(f"Slack notification: {message}")
        
        # Example of how you might send to Slack (commented out):
        # webhook_url = os.getenv("SLACK_WEBHOOK_URL")
        # if webhook_url:
        #     requests.post(webhook_url, json={"text": message})
        
        context.log.info("Slack notification sent successfully")
    except Exception as e:
        context.log.error(f"Failed to send Slack notification: {str(e)}")
        # Don't fail the pipeline if notification fails
        pass


@job
def etl_import_mondo():
    """ETL pipeline for importing Mondo ontology data."""
    color = params_validate()
    mondo_data = download_mondo_terms()
    normalized_data = normalized_mondo_terms(mondo_data)
    index_data = index_mondo_terms(normalized_data)
    published_data = publish_mondo(index_data, color)
    slack(published_data)


if __name__ == "__main__":
    # Execute the job with a default color parameter
    result = etl_import_mondo.execute_in_process(
        run_config={
            "ops": {
                "params_validate": {
                    "inputs": {"color": {"value": "blue"}}
                }
            }
        }
    )