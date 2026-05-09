import os
import subprocess
import requests
import boto3
from prefect import flow, task

@task
def params_validate(color: str) -> dict:
    """Validate pipeline parameters."""
    if not color:
        raise ValueError("Color parameter cannot be empty")
    return {"color": color}

@task
def download_mondo_terms() -> dict:
    """Download Mondo OBO file from GitHub releases and upload to S3."""
    github_api_url = "https://api.github.com/repos/monarch-initiative/mondo/releases/latest"
    response = requests.get(github_api_url)
    response.raise_for_status()
    release_data = response.json()

    assets = release_data.get("assets", [])
    obo_asset = next((a for a in assets if a["name"].endswith(".obo")), None)
    if not obo_asset:
        raise ValueError("No .obo file found in latest release")

    download_url = obo_asset["browser_download_url"]
    version = release_data["tag_name"]
    local_file = "mondo.obo"

    print(f"Downloading Mondo OBO from {download_url}")
    obo_response = requests.get(download_url)
    obo_response.raise_for_status()
    with open(local_file, "wb") as f:
        f.write(obo_response.content)

    env = os.getenv("ENV", "dev")
    s3_bucket = f"cqgc-{env}-app-datalake/raw/landing/mondo"
    s3_key = "mondo.obo"

    print(f"Uploading to s3://{s3_bucket}/{s3_key}")
    s3_client = boto3.client("s3")
    s3_client.upload_file(local_file, s3_bucket, s3_key)

    return {"mondo_file": local_file, "version": version}

@task
def normalized_mondo_terms(mondo_file: str, version: str, spark_class: str, spark_config: str, k8s_context: str, exclude_root: str) -> str:
    """Normalize Mondo terms using Spark processing."""
    env = os.getenv("ENV", "dev")
    cmd = [
        "spark-submit",
        f"--class={spark_class}",
        f"--conf=spark.kubernetes.context={k8s_context}",
        f"--conf=spark.config={spark_config}",
        f"--exclude-root={exclude_root}",
        f"s3://{env}-app-datalake/raw/landing/mondo/mondo.obo",
        f"s3://{env}-app-datalake/public/mondo_terms"
    ]
    print(f"Executing Spark job: {' '.join(cmd)}")
    # subprocess.run(cmd, check=True)
    return "public/mondo_terms"

@task
def index_mondo_terms(processed_data: str, version: str, template: str, spark_class: str, spark_config: str, index_name: str, index_type: str, config_file: str) -> str:
    """Index normalized Mondo terms to Elasticsearch."""
    cmd = [
        "spark-submit",
        f"--class={spark_class}",
        f"--conf=spark.config={spark_config}",
        f"--index-name={index_name}",
        f"--index-type={index_type}",
        f"--config-file={config_file}",
        f"s3://{os.getenv('ENV', 'dev')}-app-datalake/public/mondo_terms",
        template
    ]
    print(f"Executing Spark job: {' '.join(cmd)}")
    # subprocess.run(cmd, check=True)
    return index_name

@task
def publish_mondo(version: str, index_name: str, color: str) -> str:
    """Publish indexed Mondo data."""
    print(f"Publishing Mondo index '{index_name}' with version '{version}' and color '{color}'")
    return f"Published Mondo index: {index_name}"

@task
def slack(status: str, color: str) -> None:
    """Send completion notification to Slack."""
    webhook_url = os.getenv("SLACK_WEBHOOK_URL", "https://hooks.slack.com/services/PLACEHOLDER")
    payload = {
        "text": f"Pipeline 'etl_import_mondo' completed with status: {status}. Color: {color}"
    }
    print(f"Sending Slack notification: {payload}")
    # requests.post(webhook_url, json=payload)

@flow(name="etl_import_mondo")
def etl_import_mondo(color: str = "default") -> None:
    """ETL pipeline for importing Mondo ontology data.

    Scheduling: Manual execution. Deploy with `prefect deployment create` and run via `prefect deployment run`.
    To schedule automatically, configure a cron or interval schedule in the Prefect deployment YAML or UI.
    """
    params = params_validate(color)
    color_val = params["color"]

    download_result = download_mondo_terms()
    mondo_file = download_result["mondo_file"]
    version = download_result["version"]

    processed_data = normalized_mondo_terms(
        mondo_file=mondo_file,
        version=version,
        spark_class="bio.ferlab.HPOMain",
        spark_config="config-etl-medium",
        k8s_context="ETL",
        exclude_root="MONDO:0700096"
    )

    index_name = index_mondo_terms(
        processed_data=processed_data,
        version=version,
        template="mondo_terms_template.json",
        spark_class="bio.ferlab.clin.etl.es.Indexer",
        spark_config="config-etl-singleton",
        index_name="mondo",
        index_type="mondo_terms",
        config_file=f"config/{os.getenv('ENV', 'dev')}.conf"
    )

    publish_mondo(version=version, index_name=index_name, color=color_val)
    slack(status="success", color=color_val)

if __name__ == "__main__":
    etl_import_mondo(color="test_color")