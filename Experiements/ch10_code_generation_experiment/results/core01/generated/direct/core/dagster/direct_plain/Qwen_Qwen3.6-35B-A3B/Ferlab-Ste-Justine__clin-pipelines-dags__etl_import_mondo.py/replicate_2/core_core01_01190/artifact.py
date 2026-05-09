import os
import subprocess
import requests
from dagster import op, job, In, Out

@op(out={"color": Out(str)})
def params_validate(context):
    """Validate pipeline parameters. Mechanism: python_callable."""
    color = context.op_config.get("color", "dev")
    context.log.info(f"Validating pipeline parameters. Color: {color}")
    return color

@op(
    ins={"color": In(str)},
    out={"mondo_file": Out(str), "version": Out(str)}
)
def download_mondo_terms(context, color):
    """Download Mondo OBO file from GitHub releases and upload to S3.
    Mechanism: http_request + shell_command."""
    url = "https://github.com/monarch-initiative/mondo/releases/latest/download/mondo.obo"
    context.log.info(f"Downloading Mondo OBO from {url}")
    response = requests.get(url, timeout=60)
    response.raise_for_status()

    with open("mondo.obo", "wb") as f:
        f.write(response.content)

    version = response.headers.get("x-github-request-id", "latest")
    bucket = f"cqgc-{color}-app-datalake/raw/landing/mondo"
    context.log.info(f"Uploading to S3 bucket: {bucket}")
    subprocess.run(["aws", "s3", "cp", "mondo.obo", f"s3://{bucket}/mondo.obo"], check=False)
    return "mondo.obo", version

@op(
    ins={"mondo_file": In(str), "version": In(str)},
    out={"processed_data": Out(str)}
)
def normalized_mondo_terms(context, mondo_file, version):
    """Normalize Mondo terms using Spark processing.
    Mechanism: shell_command."""
    cmd = [
        "spark-submit",
        "--class", "bio.ferlab.HPOMain",
        "--conf", "spark.app.name=normalize_mondo",
        "--conf", "spark.kubernetes.context=ETL",
        "--exclude_root", "MONDO:0700096",
        mondo_file
    ]
    context.log.info(f"Running Spark job to normalize Mondo terms. Version: {version}")
    subprocess.run(cmd, check=False)
    return "public/mondo_terms"

@op(
    ins={"processed_data": In(str), "version": In(str)},
    out={"index": Out(str)}
)
def index_mondo_terms(context, processed_data, version):
    """Index normalized Mondo terms to Elasticsearch.
    Mechanism: shell_command."""
    cmd = [
        "spark-submit",
        "--class", "bio.ferlab.clin.etl.es.Indexer",
        "--conf", "spark.app.name=index_mondo",
        "--conf", "spark.kubernetes.context=ETL",
        "--index_name", "mondo",
        "--index_type", "mondo_terms",
        "--config_file", f"config/{version}.conf",
        processed_data
    ]
    context.log.info(f"Indexing Mondo terms to Elasticsearch. Version: {version}")
    subprocess.run(cmd, check=False)
    return "mondo"

@op(
    ins={"version": In(str), "index": In(str)},
    out={"status": Out(str)}
)
def publish_mondo(context, version, index):
    """Publish indexed Mondo data.
    Mechanism: shell_command."""
    cmd = [
        "spark-submit",
        "--class", "bio.ferlab.clin.etl.es.Publisher",
        "--index_name", index,
        "--color", version,
        "--version", version
    ]
    context.log.info(f"Publishing Mondo index: {index}. Version: {version}")
    subprocess.run(cmd, check=False)
    return "Published"

@op(
    ins={"status": In(str)},
    out={"notification": Out(str)}
)
def slack(context, status):
    """Send completion notification.
    Mechanism: notification."""
    webhook_url = os.getenv("SLACK_WEBHOOK_URL", "https://hooks.slack.com/services/FAKE/WEBHOOK/URL")
    payload = {"text": f"Pipeline etl_import_mondo completed with status: {status}"}
    context.log.info("Sending Slack notification")
    requests.post(webhook_url, json=payload, timeout=10)
    return "sent"

@job(
    config={"color": {"value": "dev"}},
    name="etl_import_mondo"
)
def etl_import_mondo():
    color = params_validate()
    mondo_file, version = download_mondo_terms(color)
    processed_data = normalized_mondo_terms(mondo_file, version)
    index = index_mondo_terms(processed_data, version)
    status = publish_mondo(version, index)
    slack(status)

if __name__ == "__main__":
    etl_import_mondo.execute_in_process()