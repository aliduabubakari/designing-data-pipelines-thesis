from dagster import job, op


@op
def params_validate(context, color: str):
    """Validate pipeline parameters."""
    if not color:
        raise ValueError("Parameter 'color' is required.")
    context.log.info(f"Validated color parameter: {color}")
    return color


@op
def download_mondo_terms(context):
    """Download Mondo OBO file from GitHub releases."""
    import requests
    import re
    from urllib.parse import urljoin

    # Fetch latest release
    releases_url = "https://github.com/monarch-initiative/mondo/releases/latest"
    response = requests.get(releases_url)
    response.raise_for_status()
    latest_url = response.url  # e.g., https://github.com/monarch-initiative/mondo/releases/tag/v2023-01-01

    # Extract version tag
    version = latest_url.split("/")[-1]
    context.log.info(f"Latest Mondo version: {version}")

    # Construct download URL for mondo.obo
    download_url = f"https://github.com/monarch-initiative/mondo/releases/download/{version}/mondo.obo"

    # Download file
    obo_response = requests.get(download_url)
    obo_response.raise_for_status()

    # In a real pipeline, we'd upload to S3 here.
    # For this example, we just return the version and assume file is available.
    context.log.info("Downloaded mondo.obo")
    return {"version": version}


@op
def normalized_mondo_terms(context, mondo_metadata: dict):
    """Normalize Mondo terms using Spark (simulated)."""
    version = mondo_metadata["version"]
    context.log.info(f"Normalizing Mondo terms for version {version} using Spark job (simulated).")
    # Simulate Spark processing
    return {"version": version, "normalized_path": "cqgc-{env}-app-datalake/public/mondo_terms"}


@op
def index_mondo_terms(context, normalized_output: dict):
    """Index normalized Mondo terms to Elasticsearch (simulated)."""
    version = normalized_output["version"]
    context.log.info(f"Indexing Mondo terms (v{version}) to Elasticsearch (simulated).")
    return {"version": version, "index_name": "mondo"}


@op
def publish_mondo(context, index_output: dict, color: str):
    """Publish indexed Mondo data (simulated)."""
    version = index_output["version"]
    context.log.info(f"Publishing Mondo index (v{version}) with color {color} (simulated).")
    return {"published": True, "version": version}


@op
def slack(context, publish_result: dict):
    """Send completion notification (simulated)."""
    version = publish_result["version"]
    context.log.info(f"Sending Slack notification: Mondo ETL v{version} completed successfully.")


@job
def etl_import_mondo():
    color = params_validate()
    downloaded = download_mondo_terms()
    normalized = normalized_mondo_terms(downloaded)
    indexed = index_mondo_terms(normalized)
    published = publish_mondo(indexed, color)
    slack(published)


if __name__ == "__main__":
    etl_import_mondo.execute_in_process(
        run_config={"ops": {"params_validate": {"inputs": {"color": "blue"}}}}
    )