import os
import requests
from dagster import op, job, Field, String, get_dagster_logger
from dagster_aws.s3 import S3Resource
from dagster_spark import spark_resource
from elasticsearch import Elasticsearch
from slack_sdk import WebClient

logger = get_dagster_logger()

@op(
    config_schema={
        "color": Field(String, description="Deployment color parameter")
    }
)
def params_validate(context):
    color = context.op_config["color"]
    if color not in ["blue", "green"]:
        raise ValueError("Color must be 'blue' or 'green'")
    logger.info(f"Validated color parameter: {color}")
    return color

@op(required_resource_keys={"s3"})
def download_mondo_terms(context):
    releases_url = "https://api.github.com/repos/monarch-initiative/mondo/releases/latest"
    response = requests.get(releases_url)
    response.raise_for_status()
    release_data = response.json()
    
    obo_asset = None
    for asset in release_data.get("assets", []):
        if asset["name"].endswith(".obo"):
            obo_asset = asset
            break
    
    if not obo_asset:
        raise ValueError("No OBO file found in latest release")
    
    obo_url = obo_asset["browser_download_url"]
    obo_response = requests.get(obo_url)
    obo_response.raise_for_status()
    
    s3_key = f"raw/landing/mondo/mondo_{release_data['tag_name']}.obo"
    context.resources.s3.put_object(
        Bucket=f"cqgc-{os.getenv('ENV', 'dev')}-app-datalake",
        Key=s3_key,
        Body=obo_response.content
    )
    
    logger.info(f"Downloaded and uploaded Mondo OBO file: {s3_key}")
    return {
        "s3_path": s3_key,
        "version": release_data["tag_name"]
    }

@op(required_resource_keys={"spark"})
def normalized_mondo_terms(context, download_result):
    spark_config = {
        "spark_class": "bio.ferlab.HPOMain",
        "spark_conf": "config-etl-medium",
        "k8s_context": "ETL",
        "exclude_root": "MONDO:0700096"
    }
    
    result = context.resources.spark.run_spark_job(
        main_class=spark_config["spark_class"],
        spark_conf=spark_config["spark_conf"],
        arguments=[
            "--input", download_result["s3_path"],
            "--output", f"s3a://cqgc-{os.getenv('ENV', 'dev')}-app-datalake/public/mondo_terms",
            "--exclude-root", spark_config["exclude_root"]
        ]
    )
    
    logger.info("Normalized Mondo terms using Spark")
    return {
        "processed_path": f"public/mondo_terms/{download_result['version']}",
        "version": download_result["version"]
    }

@op(required_resource_keys={"spark", "elasticsearch"})
def index_mondo_terms(context, normalized_result):
    template_path = "mondo_terms_template.json"
    
    spark_config = {
        "spark_class": "bio.ferlab.clin.etl.es.Indexer",
        "spark_conf": "config-etl-singleton",
        "index_name": "mondo",
        "index_type": "mondo_terms"
    }
    
    result = context.resources.spark.run_spark_job(
        main_class=spark_config["spark_class"],
        spark_conf=spark_config["spark_conf"],
        arguments=[
            "--input", f"s3a://cqgc-{os.getenv('ENV', 'dev')}-app-datalake/{normalized_result['processed_path']}",
            "--config", f"config/{os.getenv('ENV', 'dev')}.conf",
            "--index", spark_config["index_name"],
            "--index-type", spark_config["index_type"]
        ]
    )
    
    logger.info("Indexed Mondo terms to Elasticsearch")
    return normalized_result["version"]

@op(required_resource_keys={"spark"})
def publish_mondo(context, version, color):
    spark_config = {
        "spark_class": "bio.ferlab.clin.etl.es.Publisher",
        "spark_conf": "config-etl-medium"
    }
    
    result = context.resources.spark.run_spark_job(
        main_class=spark_config["spark_class"],
        spark_conf=spark_config["spark_conf"],
        arguments=[
            "--version", version,
            "--color", color,
            "--env", os.getenv("ENV", "dev")
        ]
    )
    
    logger.info("Published Mondo data")
    return f"Published Mondo version {version}"

@op(required_resource_keys={"slack"})
def slack(context, publish_result):
    message = f"Mondo ETL pipeline completed successfully: {publish_result}"
    context.resources.slack.chat_postMessage(
        channel="#pipeline-notifications",
        text=message
    )
    logger.info("Sent Slack notification")

@job(
    resource_defs={
        "s3": S3Resource(region_name="us-east-1"),
        "spark": spark_resource,
        "elasticsearch": Elasticsearch(resource_config={"hosts": [os.getenv("ES_HOST", "localhost:9200")]}),
        "slack": WebClient(token=os.getenv("SLACK_TOKEN"))
    }
)
def etl_import_mondo():
    color = params_validate()
    download_result = download_mondo_terms()
    normalized_result = normalized_mondo_terms(download_result)
    version = index_mondo_terms(normalized_result)
    publish_result = publish_mondo(version, color)
    slack(publish_result)

if __name__ == "__main__":
    etl_import_mondo.execute_in_process()