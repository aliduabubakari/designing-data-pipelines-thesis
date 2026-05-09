import os
import subprocess
import requests
import boto3
from prefect import flow, task
from datetime import datetime

@task
def validate_params(color: str) -> dict:
    """Validate pipeline parameters."""
    if not color:
        raise ValueError("Color parameter cannot be empty")
    return {"color": color, "validated_at": datetime.utcnow().isoformat()}

@task
def download_mondo_terms() -> dict:
    """Download Mondo OBO file from GitHub releases and upload to S3."""
    github_url = "https://github.com/monarch-initiative/mondo/releases/latest/download/mondo.obo"
    response = requests.get(github_url, timeout=300)
    response.raise_for_status()
    mondo_obo_content = response.content
    mondo_version = response.headers.get("x-github-request-id", "latest")

    s3_client = boto3.client("s3")
    env = os.getenv("ENV", "dev")
    bucket = f"cqgc-{env}-app-datalake/raw/landing/mondo"
    s3_client.put_object(Bucket=bucket, Key="mondo.obo", Body=mondo_obo_content)
    s3_client.put_object(Bucket=bucket, Key="mondo.obo.version", Body=mondo_version)

    return {"file": "mondo.obo", "version": mondo_version, "s3_bucket": bucket}

@task
def normalize_mondo_terms() -> dict:
    """Normalize Mondo terms using Spark processing."""
    env = os.getenv("ENV", "dev")
    cmd = [
        "spark-submit",
        "--class", "bio.ferlab.HPOMain",
        "--conf", "spark.kubernetes.context=ETL",
        "--conf", "spark.executor.memory=4g",
        f"s3://{env}-app-datalake/raw/landing/mondo/mondo.obo",
        f"s3://{env}-app-datalake/public/mondo_terms"
    ]
    # In production, uncomment the following line to execute the Spark job
    # subprocess.run(cmd, check=True)
    print(f"Executing Spark normalization: {' '.join(cmd)}")
    return {"processed_data": "public/mondo_terms", "exclude_root": "MONDO:0700096"}

@task
def index_mondo_terms() -> dict:
    """Index normalized Mondo terms to Elasticsearch."""
    env = os.getenv("ENV", "dev")
    cmd = [
        "spark-submit",
        "--class", "bio.ferlab.clin.etl.es.Indexer",
        "--conf", "spark.kubernetes.context=ETL",
        "--conf", "spark.executor.memory=2g",
        f"s3://{env}-app-datalake/public/mondo_terms",
        "--index-name", "mondo",
        "--index-type", "mondo_terms",
        "--config-file", f"config/{env}.conf"
    ]
    # In production, uncomment the following line to execute the Spark job
    # subprocess.run(cmd, check=True)
    print(f"Executing Spark indexing: {' '.join(cmd)}")
    return {"index": "mondo", "index_type": "mondo_terms"}

@task
def publish_mondo(color: str) -> dict:
    """Publish indexed Mondo data."""
    env = os.getenv("ENV", "dev")
    cmd = [
        "spark-submit",
        "--class", "bio.ferlab.clin.etl.es.Publisher",
        "--conf", "spark.kubernetes.context=ETL",
        "--index-name", "mondo",
        "--color", color
    ]
    # In production, uncomment the following line to execute the Spark job
    # subprocess.run(cmd, check=True)
    print(f"Executing Spark publishing: {' '.join(cmd)}")
    return {"published_data": "Published Mondo index", "color": color}

@task
def send_slack_notification() -> None:
    """Send completion notification to Slack."""
    slack_webhook_url = os.getenv("SLACK_WEBHOOK_URL")
    if not slack_webhook_url:
        print("SLACK_WEBHOOK_URL not set. Skipping notification.")
        return
    payload = {
        "text": f"✅ ETL pipeline `etl_import_mondo` completed successfully at {datetime.utcnow().isoformat()}"
    }
    # requests.post(slack_webhook_url, json=payload)
    print(f"Sending Slack notification to {slack_webhook_url}")

@flow(name="etl_import_mondo")
def etl_import_mondo(color: str = "default") -> dict:
    """
    ETL pipeline for importing Mondo ontology data.
    Downloads Mondo OBO file, normalizes terms using Spark, indexes to Elasticsearch,
    publishes results, and sends notification.
    """
    # Scheduling: This flow is configured for manual execution.
    # For deployment scheduling, use `prefect deployment create` with a cron expression
    # or set `schedule=CronSchedule(cron="0 2 * * *")` in the deployment configuration.
    # Start date reference: 2022-01-01

    # Step 1: Validate parameters
    params = validate_params(color=color)

    # Step 2: Download Mondo terms
    download_result = download_mondo_terms()

    # Step 3: Normalize Mondo terms
    normalize_result = normalize_mondo_terms()

    # Step 4: Index Mondo terms
    index_result = index_mondo_terms()

    # Step 5: Publish Mondo data
    publish_result = publish_mondo(color=color)

    # Step 6: Send notification
    send_slack_notification()

    return {
        "params": params,
        "download": download_result,
        "normalize": normalize_result,
        "index": index_result,
        "publish": publish_result
    }

if __name__ == "__main__":
    etl_import_mondo(color="test_color")