import os
import requests
import subprocess
from dagster import job, op, get_dagster_logger


@op
def params_validate(context, color: str):
    if not color:
        raise ValueError("Parameter 'color' is required")
    context.log.info(f"Validated parameters: color={color}")
    return color


@op
def download_mondo_terms(context):
    url = "https://github.com/monarch-initiative/mondo/releases/latest/download/mondo-base.obo"
    output_file = "mondo.obo"
    context.log.info(f"Downloading Mondo OBO from {url} to {output_file}")

    response = requests.get(url)
    response.raise_for_status()

    with open(output_file, "wb") as f:
        f.write(response.content)

    # Simulate version extraction (in real case, parse OBO header)
    version = "latest"  # Placeholder; real implementation would extract from file
    context.log.info(f"Downloaded Mondo OBO version: {version}")
    return {"file_path": output_file, "version": version}


@op
def normalized_mondo_terms(context, mondo_data: dict):
    input_file = mondo_data["file_path"]
    version = mondo_data["version"]
    exclude_root = "MONDO:0700096"
    spark_class = "bio.ferlab.HPOMain"
    output_path = "cqgc-{env}-app-datalake/public/mondo_terms".format(env=os.getenv("ENV", "dev"))

    context.log.info(f"Normalizing Mondo terms from {input_file} (version {version})")

    # Simulate Spark job via subprocess (in real deployment, use Dagster Spark resources)
    cmd = [
        "spark-submit",
        "--class", spark_class,
        "--conf", "spark.executor.memory=4g",
        "etl-app.jar",
        "--input", input_file,
        "--output", output_path,
        "--exclude-root", exclude_root,
        "--version", version
    ]
    result = subprocess.run(cmd, capture_output=True, text=True)
    if result.returncode != 0:
        raise RuntimeError(f"Spark job failed: {result.stderr}")

    context.log.info(f"Normalized Mondo terms written to {output_path}")
    return {"processed_path": output_path, "version": version}


@op
def index_mondo_terms(context, normalized_data: dict):
    processed_path = normalized_data["processed_path"]
    version = normalized_data["version"]
    index_name = "mondo"
    index_type = "mondo_terms"
    config_file = f"config/{os.getenv('ENV', 'dev')}.conf"
    spark_class = "bio.ferlab.clin.etl.es.Indexer"

    context.log.info(f"Indexing {processed_path} to Elasticsearch index {index_name}")

    cmd = [
        "spark-submit",
        "--class", spark_class,
        "--conf", "spark.executor.memory=2g",
        "indexer-app.jar",
        "--input", processed_path,
        "--index", index_name,
        "--type", index_type,
        "--config", config_file,
        "--version", version
    ]
    result = subprocess.run(cmd, capture_output=True, text=True)
    if result.returncode != 0:
        raise RuntimeError(f"Elasticsearch indexing failed: {result.stderr}")

    context.log.info(f"Indexed Mondo terms to {index_name}")
    return {"index": index_name, "version": version}


@op
def publish_mondo(context, indexed_data: dict, color: str):
    index_name = indexed_data["index"]
    version = indexed_data["version"]
    context.log.info(f"Publishing Mondo index {index_name} (version {version}) with color {color}")
    # Simulate publish step (e.g., update alias, notify downstream)
    return {"published_index": index_name, "color": color}


@op
def slack(context, publish_result: dict):
    index_name = publish_result["published_index"]
    color = publish_result["color"]
    message = f"Mondo ETL completed successfully!\nIndex: {index_name}\nColor: {color}"
    context.log.info(f"Sending Slack notification: {message}")
    # In real implementation, use Slack webhook or API
    # For now, just log
    get_dagster_logger().info(f"Slack notification would be sent: {message}")


@job
def etl_import_mondo():
    color = params_validate()
    mondo_data = download_mondo_terms()
    normalized_data = normalized_mondo_terms(mondo_data)
    indexed_data = index_mondo_terms(normalized_data)
    publish_result = publish_mondo(indexed_data, color)
    slack(publish_result)


if __name__ == "__main__":
    etl_import_mondo.execute_in_process(
        run_config={
            "ops": {
                "params_validate": {"inputs": {"color": "blue"}}
            }
        }
    )