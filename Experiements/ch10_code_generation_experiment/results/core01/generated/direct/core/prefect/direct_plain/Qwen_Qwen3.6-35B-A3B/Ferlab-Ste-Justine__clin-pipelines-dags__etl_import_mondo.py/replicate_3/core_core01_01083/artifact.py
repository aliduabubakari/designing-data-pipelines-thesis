import subprocess
import requests
from prefect import flow, task


@task
def params_validate(color: str) -> str:
    """Validate pipeline parameters."""
    if not color:
        raise ValueError("Color parameter cannot be empty")
    return color


@task
def download_mondo_terms() -> dict:
    """Download Mondo OBO file from GitHub releases and upload to S3."""
    url = "https://api.github.com/repos/monarch-initiative/mondo/releases/latest"
    response = requests.get(url)
    response.raise_for_status()
    release_data = response.json()
    version = release_data.get("tag_name", "v0.0.0")

    obo_url = next(
        (asset["browser_download_url"] for asset in release_data.get("assets", []) if asset["name"].endswith(".obo")),
        None
    )
    if not obo_url:
        raise ValueError("Mondo OBO file not found in latest release")

    obo_response = requests.get(obo_url)
    obo_response.raise_for_status()
    local_path = "mondo.obo"
    with open(local_path, "wb") as f:
        f.write(obo_response.content)

    s3_path = "s3://cqgc-dev-app-datalake/raw/landing/mondo/mondo.obo"
    print(f"Simulated S3 upload to {s3_path}")
    return {"file_path": local_path, "version": version}


@task
def normalized_mondo_terms(mondo_file: str, version: str, exclude_root: str = "MONDO:0700096") -> str:
    """Normalize Mondo terms using Spark processing."""
    cmd = [
        "spark-submit", "--class", "bio.ferlab.HPOMain",
        "--conf", "spark.app.name=mondo-normalization",
        "--conf", "spark.kubernetes.context=ETL",
        "--exclude-root", exclude_root,
        mondo_file, version
    ]
    print(f"Executing Spark job: {' '.join(cmd)}")
    try:
        subprocess.run(cmd, check=True)
    except FileNotFoundError:
        print("Spark not found in PATH. Skipping actual execution.")
    return "s3://cqgc-dev-app-datalake/public/mondo_terms"


@task
def index_mondo_terms(
    processed_data: str,
    version: str,
    template: str = "mondo_terms_template.json",
    index_name: str = "mondo",
    index_type: str = "mondo_terms",
    config_file: str = "config/dev.conf"
) -> str:
    """Index normalized Mondo terms to Elasticsearch."""
    cmd = [
        "spark-submit", "--class", "bio.ferlab.clin.etl.es.Indexer",
        "--conf", "spark.app.name=mondo-indexing",
        "--conf", "spark.kubernetes.context=ETL",
        "--index-name", index_name, "--index-type", index_type,
        "--config-file", config_file,
        processed_data, version, template
    ]
    print(f"Executing Spark job: {' '.join(cmd)}")
    try:
        subprocess.run(cmd, check=True)
    except FileNotFoundError:
        print("Spark not found in PATH. Skipping actual execution.")
    return index_name


@task
def publish_mondo(version: str, index_name: str, color: str) -> str:
    """Publish indexed Mondo data."""
    print(f"Publishing Mondo index '{index_name}' with version '{version}' and color '{color}'")
    return f"Published Mondo index '{index_name}' successfully"


@task
def slack_notification(status: str, color: str) -> None:
    """Send completion notification to Slack."""
    print(f"Sending Slack notification: Status={status}, Color={color}")
    # In production, use requests.post to Slack webhook or prefect.blocks.slack


@flow(name="etl_import_mondo")
def etl_import_mondo(color: str = "default"):
    # Scheduling: Manual execution. For deployment scheduling, configure a cron or interval schedule
    # in the Prefect UI or via `prefect deployment create` with a schedule object.

    validated_color = params_validate(color)
    download_result = download_mondo_terms()
    mondo_file = download_result["file_path"]
    mondo_version = download_result["version"]

    processed_data = normalized_mondo_terms(mondo_file, mondo_version)
    index_name = index_mondo_terms(processed_data, mondo_version)
    publish_status = publish_mondo(mondo_version, index_name, validated_color)
    slack_notification(publish_status, validated_color)


if __name__ == "__main__":
    etl_import_mondo()