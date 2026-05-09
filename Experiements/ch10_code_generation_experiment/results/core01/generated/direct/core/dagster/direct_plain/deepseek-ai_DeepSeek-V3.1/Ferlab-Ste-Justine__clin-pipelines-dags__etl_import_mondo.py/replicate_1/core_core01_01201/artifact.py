from dagster import op, job, Field, String
import requests
import boto3
from datetime import datetime
import json
import subprocess
import time

# Minimal resource/config stubs
S3_BUCKET = "cqgc-dev-app-datalake"
ELASTICSEARCH_HOST = "localhost:9200"
SLACK_WEBHOOK_URL = "https://hooks.slack.com/services/placeholder"
GITHUB_RELEASES_URL = "https://api.github.com/repos/monarch-initiative/mondo/releases/latest"

@op(
    config_schema={
        "color": Field(String, description="Deployment color parameter", default_value="blue")
    }
)
def params_validate(context):
    color = context.op_config["color"]
    context.log.info(f"Validated color parameter: {color}")
    return color

@op
def download_mondo_terms(context, color):
    # Get latest release info from GitHub
    response = requests.get(GITHUB_RELEASES_URL)
    response.raise_for_status()
    release_data = response.json()
    version = release_data["tag_name"]
    
    # Find OBO download URL
    obo_asset = next((asset for asset in release_data["assets"] 
                     if asset["name"].endswith(".obo")), None)
    if not obo_asset:
        raise Exception("No OBO file found in latest release")
    
    # Download OBO file
    obo_response = requests.get(obo_asset["browser_download_url"])
    obo_response.raise_for_status()
    obo_content = obo_response.content
    
    # Upload to S3
    s3_client = boto3.client('s3')
    s3_key = f"raw/landing/mondo/mondo_{version}.obo"
    s3_client.put_object(
        Bucket=S3_BUCKET,
        Key=s3_key,
        Body=obo_content
    )
    
    context.log.info(f"Downloaded and uploaded Mondo version {version}")
    return {"version": version, "s3_key": s3_key}

@op(
    config_schema={
        "spark_class": Field(String, default_value="bio.ferlab.HPOMain"),
        "spark_config": Field(String, default_value="config-etl-medium"),
        "k8s_context": Field(String, default_value="ETL"),
        "exclude_root": Field(String, default_value="MONDO:0700096")
    }
)
def normalized_mondo_terms(context, download_result):
    version = download_result["version"]
    s3_key = download_result["s3_key"]
    
    # Stub Spark job execution - in real implementation would use proper Spark submit
    spark_command = [
        "spark-submit",
        "--class", context.op_config["spark_class"],
        "--master", f"k8s://https://kubernetes.default.svc",
        "--deploy-mode", "cluster",
        "--conf", f"spark.kubernetes.context={context.op_config['k8s_context']}",
        "--conf", f"spark.executor.instances=2",
        f"--conf=spark.app.name=normalize_mondo_{version}",
        f"--conf=spark.input.path=s3a://{S3_BUCKET}/{s3_key}",
        f"--conf=spark.output.path=s3a://{S3_BUCKET}/public/mondo_terms/{version}",
        f"--conf=spark.exclude.root={context.op_config['exclude_root']}"
    ]
    
    context.log.info(f"Would execute: {' '.join(spark_command)}")
    # In real implementation: subprocess.run(spark_command, check=True)
    
    return {"version": version, "processed_path": f"public/mondo_terms/{version}"}

@op(
    config_schema={
        "spark_class": Field(String, default_value="bio.ferlab.clin.etl.es.Indexer"),
        "spark_config": Field(String, default_value="config-etl-singleton"),
        "index_name": Field(String, default_value="mondo"),
        "index_type": Field(String, default_value="mondo_terms"),
        "config_file": Field(String, default_value="config/dev.conf")
    }
)
def index_mondo_terms(context, normalized_result):
    version = normalized_result["version"]
    processed_path = normalized_result["processed_path"]
    
    # Load index template
    with open("mondo_terms_template.json", "r") as f:
        template_content = f.read()
    
    # Stub Spark indexing job
    spark_command = [
        "spark-submit",
        "--class", context.op_config["spark_class"],
        "--master", "local[*]",
        f"--conf=spark.input.path=s3a://{S3_BUCKET}/{processed_path}",
        f"--conf=spark.es.nodes={ELASTICSEARCH_HOST}",
        f"--conf=spark.es.index={context.op_config['index_name']}_{version}",
        f"--conf=spark.es.index.type={context.op_config['index_type']}"
    ]
    
    context.log.info(f"Would execute indexing: {' '.join(spark_command)}")
    # In real implementation: subprocess.run(spark_command, check=True)
    
    return {"version": version, "index_name": f"{context.op_config['index_name']}_{version}"}

@op(
    config_schema={
        "color": Field(String, default_value="blue")
    }
)
def publish_mondo(context, index_result, color_param):
    version = index_result["version"]
    index_name = index_result["index_name"]
    color = context.op_config["color"]
    
    # Stub publishing logic - would involve updating aliases, validation, etc.
    context.log.info(f"Publishing Mondo index {index_name} with color {color}")
    
    return {"version": version, "published": True, "color": color}

@op
def slack(context, publish_result):
    version = publish_result["version"]
    color = publish_result["color"]
    
    # Send Slack notification
    message = {
        "text": f"Mondo ETL pipeline completed successfully for version {version} (color: {color})",
        "username": "Mondo ETL Bot",
        "icon_emoji": ":dna:"
    }
    
    try:
        response = requests.post(SLACK_WEBHOOK_URL, json=message)
        response.raise_for_status()
        context.log.info("Slack notification sent successfully")
    except Exception as e:
        context.log.error(f"Failed to send Slack notification: {e}")
    
    return {"notified": True}

@job
def etl_import_mondo():
    color_param = params_validate()
    download_result = download_mondo_terms(color_param)
    normalized_result = normalized_mondo_terms(download_result)
    index_result = index_mondo_terms(normalized_result)
    publish_result = publish_mondo(index_result, color_param)
    slack(publish_result)

if __name__ == "__main__":
    etl_import_mondo.execute_in_process()