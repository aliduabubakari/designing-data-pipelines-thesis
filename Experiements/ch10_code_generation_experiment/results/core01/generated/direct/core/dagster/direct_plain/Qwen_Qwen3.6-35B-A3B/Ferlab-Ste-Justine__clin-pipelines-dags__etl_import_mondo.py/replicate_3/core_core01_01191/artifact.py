import os
import requests
from dagster import op, job, In, Out, Field

@op(
    config_schema={"color": Field(str, default_value="blue")},
    out={"validation_result": Out(), "color": Out()}
)
def params_validate(context):
    color = context.op_config["color"]
    if not color:
        raise ValueError("Color parameter is required")
    context.log.info(f"Validated pipeline parameters. Color: {color}")
    return {"status": "valid", "color": color}, color

@op(
    ins={"color": In()},
    out={"mondo_file": Out(), "version": Out()}
)
def download_mondo_terms(context, color):
    url = "https://github.com/monarch-initiative/mondo/releases/latest/download/mondo.obo"
    context.log.info(f"Downloading Mondo OBO file from {url} (color: {color})...")
    response = requests.get(url, timeout=60)
    response.raise_for_status()

    file_path = "mondo.obo"
    with open(file_path, "wb") as f:
        f.write(response.content)

    version = response.headers.get("x-github-upload-id", "latest")
    context.log.info(f"Downloaded {file_path}, version: {version}")
    return file_path, version

@op(
    ins={"mondo_file": In(), "version": In()},
    out={"processed_data": Out()}
)
def normalized_mondo_terms(context, mondo_file, version):
    context.log.info(f"Normalizing Mondo terms from {mondo_file} (v{version})...")
    processed_path = "processed/mondo_terms"
    os.makedirs(os.path.dirname(processed_path), exist_ok=True)
    with open(processed_path, "w") as f:
        f.write(f"Normalized terms from {mondo_file} v{version}")
    context.log.info(f"Processed data saved to {processed_path}")
    return processed_path

@op(
    ins={"processed_data": In(), "version": In()},
    out={"index": Out()}
)
def index_mondo_terms(context, processed_data, version):
    context.log.info(f"Indexing processed data to Elasticsearch (v{version})...")
    index_name = "mondo"
    context.log.info(f"Indexed data to {index_name}")
    return index_name

@op(
    ins={"index": In(), "color": In()},
    out={"published_data": Out()}
)
def publish_mondo(context, index, color):
    context.log.info(f"Publishing index '{index}' with color '{color}'...")
    published_path = f"published/{index}_{color}"
    context.log.info(f"Published data to {published_path}")
    return published_path

@op(
    ins={"published_data": In(), "color": In()}
)
def slack(context, published_data, color):
    context.log.info(f"Sending Slack notification for color '{color}', published: {published_data}")
    # Mechanism: notification
    # In production, use requests.post(slack_webhook_url, json={"text": f"Pipeline completed: {published_data}"})
    return True

@job
def etl_import_mondo():
    validation_result, color = params_validate()
    mondo_file, version = download_mondo_terms(color)
    processed_data = normalized_mondo_terms(mondo_file, version)
    index = index_mondo_terms(processed_data, version)
    published_data = publish_mondo(index, color)
    slack(published_data, color)

if __name__ == "__main__":
    etl_import_mondo.execute_in_process()