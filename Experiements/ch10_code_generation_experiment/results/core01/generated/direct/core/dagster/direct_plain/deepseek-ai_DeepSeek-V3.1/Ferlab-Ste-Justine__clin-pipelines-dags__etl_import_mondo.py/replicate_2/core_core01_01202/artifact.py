from dagster import op, job, Field, Nothing
import requests
import boto3
from datetime import datetime
import json
import os
from typing import Optional

# Minimal resource/config stubs
S3_BUCKET = os.getenv('S3_BUCKET', 'cqgc-dev-app-datalake')
ELASTICSEARCH_HOST = os.getenv('ELASTICSEARCH_HOST', 'localhost')
ELASTICSEARCH_PORT = os.getenv('ELASTICSEARCH_PORT', 9200)
SLACK_WEBHOOK_URL = os.getenv('SLACK_WEBHOOK_URL', 'https://hooks.slack.com/services/placeholder')

@op(
    config_schema={
        'color': Field(str, description='Deployment color', default_value='blue')
    }
)
def params_validate(context) -> str:
    color = context.op_config['color']
    if color not in ['blue', 'green']:
        raise ValueError(f"Invalid color: {color}. Must be 'blue' or 'green'.")
    context.log.info(f"Validated color parameter: {color}")
    return color

@op
def download_mondo_terms(context, color: str) -> str:
    releases_url = "https://api.github.com/repos/monarch-initiative/mondo/releases/latest"
    response = requests.get(releases_url)
    response.raise_for_status()
    release_data = response.json()
    
    # Find OBO asset
    obo_asset = None
    for asset in release_data.get('assets', []):
        if asset['name'].endswith('.obo'):
            obo_asset = asset
            break
    
    if not obo_asset:
        raise ValueError("No OBO file found in latest release")
    
    # Download OBO file
    obo_response = requests.get(obo_asset['browser_download_url'])
    obo_response.raise_for_status()
    obo_content = obo_response.content
    
    # Upload to S3
    s3_client = boto3.client('s3')
    s3_key = f"raw/landing/mondo/mondo_{release_data['tag_name']}.obo"
    s3_client.put_object(
        Bucket=S3_BUCKET,
        Key=s3_key,
        Body=obo_content
    )
    
    context.log.info(f"Downloaded and uploaded Mondo OBO file: {s3_key}")
    return release_data['tag_name']

@op(
    config_schema={
        'spark_class': Field(str, default_value='bio.ferlab.HPOMain'),
        'spark_config': Field(str, default_value='config-etl-medium'),
        'k8s_context': Field(str, default_value='ETL'),
        'exclude_root': Field(str, default_value='MONDO:0700096')
    }
)
def normalized_mondo_terms(context, version: str) -> str:
    # Stub for Spark processing - in real implementation would use SparkSubmitOp or KubernetesPodOperator
    context.log.info(f"Normalizing Mondo terms with Spark for version {version}")
    context.log.info(f"Using Spark class: {context.op_config['spark_class']}")
    context.log.info(f"Excluding root: {context.op_config['exclude_root']}")
    
    # Simulate processing output path
    output_path = f"s3a://{S3_BUCKET}/public/mondo_terms/{version}"
    return output_path

@op(
    config_schema={
        'spark_class': Field(str, default_value='bio.ferlab.clin.etl.es.Indexer'),
        'spark_config': Field(str, default_value='config-etl-singleton'),
        'index_name': Field(str, default_value='mondo'),
        'index_type': Field(str, default_value='mondo_terms'),
        'config_file': Field(str, default_value='config/dev.conf')
    }
)
def index_mondo_terms(context, processed_data_path: str, version: str) -> str:
    # Stub for Elasticsearch indexing - in real implementation would use Spark job
    context.log.info(f"Indexing Mondo terms to Elasticsearch from {processed_data_path}")
    context.log.info(f"Creating index: {context.op_config['index_name']}")
    
    # Simulate indexing completion
    index_name = f"{context.op_config['index_name']}_{version}"
    return index_name

@op(
    config_schema={
        'color': Field(str, default_value='blue')
    }
)
def publish_mondo(context, version: str, index_name: str) -> str:
    color = context.op_config['color']
    context.log.info(f"Publishing Mondo index {index_name} with color {color}")
    
    # Simulate publication
    publication_status = f"published_{index_name}_{color}"
    return publication_status

@op
def slack(context, publication_status: str) -> None:
    # Stub for Slack notification
    message = {
        "text": f"Mondo ETL pipeline completed successfully: {publication_status}",
        "username": "Mondo ETL Bot",
        "icon_emoji": ":dna:"
    }
    
    try:
        response = requests.post(SLACK_WEBHOOK_URL, json=message)
        response.raise_for_status()
        context.log.info("Slack notification sent successfully")
    except Exception as e:
        context.log.error(f"Failed to send Slack notification: {e}")

@job
def etl_import_mondo():
    color = params_validate()
    version = download_mondo_terms(color)
    processed_data = normalized_mondo_terms(version)
    index_name = index_mondo_terms(processed_data, version)
    publication_status = publish_mondo(version, index_name)
    slack(publication_status)

if __name__ == "__main__":
    etl_import_mondo.execute_in_process()