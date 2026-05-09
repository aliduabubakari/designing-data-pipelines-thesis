import os
import requests
import subprocess
from dagster import job, op, In, Out


@op
def params_validate(context, color: str) -> str:
    if not color:
        raise ValueError("Parameter 'color' is required")
    context.log.info(f"Validated color parameter: {color}")
    return color


@op
def download_mondo_terms(context) -> dict:
    url = "https://github.com/monarch-initiative/mondo/releases/latest/download/mondo-base.obo"
    response = requests.get(url)
    response.raise_for_status()
    
    filename = "mondo.obo"
    with open(filename, "wb") as f:
        f.write(response.content)
    
    # Simulate version extraction (in real case, parse OBO header)
    version = "2024-01-01"  # placeholder
    context.log.info(f"Downloaded Mondo OBO file, version: {version}")
    
    # Simulate upload to S3 (in real case, use boto3)
    # For this example, we just note the paths
    raw_path = f"cqgc-{os.getenv('ENV', 'dev')}-app-datalake/raw/landing/mondo/{filename}"
    public_path = f"cqgc-{os.getenv('ENV', 'dev')}-app-datalake/public/mondo_terms"
    
    return {
        "obo_file": filename,
        "version": version,
        "raw_path": raw_path,
        "public_path": public_path,
    }


@op
def normalized_mondo_terms(context, input_data: dict) -> dict:
    obo_file = input_data["obo_file"]
    version = input_data["version"]
    public_path = input_data["public_path"]
    
    # Simulate Spark job execution
    spark_class = "bio.ferlab.HPOMain"
    spark_config = "config-etl-medium"
    exclude_root = "MONDO:0700096"
    
    cmd = [
        "spark-submit",
        "--class", spark_class,
        "--conf", spark_config,
        "etl.jar",
        "--input", obo_file,
        "--output", public_path,
        "--exclude-root", exclude_root,
        "--version", version,
    ]
    context.log.info(f"Running Spark job: {' '.join(cmd)}")
    result = subprocess.run(cmd, capture_output=True, text=True)
    if result.returncode != 0:
        raise RuntimeError(f"Spark job failed: {result.stderr}")
    
    context.log.info("Mondo terms normalized successfully")
    return {
        "normalized_path": public_path,
        "version": version,
    }


@op
def index_mondo_terms(context, input_data: dict) -> dict:
    normalized_path = input_data["normalized_path"]
    version = input_data["version"]
    
    # Simulate Elasticsearch indexing via Spark
    spark_class = "bio.ferlab.clin.etl.es.Indexer"
    spark_config = "config-etl-singleton"
    index_name = "mondo"
    index_type = "mondo_terms"
    env = os.getenv("ENV", "dev")
    config_file = f"config/{env}.conf"
    
    cmd = [
        "spark-submit",
        "--class", spark_class,
        "--conf", spark_config,
        "indexer.jar",
        "--input", normalized_path,
        "--index", index_name,
        "--type", index_type,
        "--config", config_file,
        "--version", version,
    ]
    context.log.info(f"Running indexing Spark job: {' '.join(cmd)}")
    result = subprocess.run(cmd, capture_output=True, text=True)
    if result.returncode != 0:
        raise RuntimeError(f"Indexing job failed: {result.stderr}")
    
    context.log.info("Mondo terms indexed to Elasticsearch")
    return {
        "index_name": index_name,
        "version": version,
    }


@op
def publish_mondo(context, input_data: dict, color: str) -> dict:
    index_name = input_data["index_name"]
    version = input_data["version"]
    
    # Simulate publish step (could be metadata update, alias switch, etc.)
    context.log.info(f"Publishing Mondo index '{index_name}' version {version} with color '{color}'")
    
    return {
        "published_index": index_name,
        "version": version,
        "color": color,
    }


@op
def slack(context, input_data: dict) -> None:
    index_name = input_data["published_index"]
    version = input_data["version"]
    color = input_data["color"]
    
    message = f"Mondo ETL pipeline completed successfully!\nIndex: {index_name}\nVersion: {version}\nColor: {color}"
    context.log.info(f"Sending Slack notification: {message}")
    
    # In real implementation, use Slack webhook or API
    # For this example, just log


@job
def etl_import_mondo():
    color = params_validate()
    downloaded = download_mondo_terms()
    normalized = normalized_mondo_terms(downloaded)
    indexed = index_mondo_terms(normalized)
    published = publish_mondo(indexed, color)
    slack(published)


if __name__ == "__main__":
    etl_import_mondo.execute_in_process()