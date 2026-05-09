import os
import io
import hashlib
import requests
import boto3
import subprocess
from prefect import flow, task

@task
def download_and_upload_ensembl_file(file_type: str, base_url: str, s3_bucket: str, s3_prefix: str, checksums: dict) -> str:
    """Download a specific Ensembl mapping file, verify its checksum, and upload to S3."""
    filename = f"Homo_sapiens.GRCh38.{file_type}.tsv.gz"
    file_url = f"{base_url}/{filename}"
    s3_key = f"{s3_prefix}/{filename}"

    # Download file from FTP/HTTP
    response = requests.get(file_url)
    response.raise_for_status()

    # Verify MD5 checksum
    expected_md5 = checksums.get(file_type)
    if expected_md5:
        actual_md5 = hashlib.md5(response.content).hexdigest()
        if actual_md5 != expected_md5:
            raise ValueError(f"Checksum mismatch for {filename}: expected {expected_md5}, got {actual_md5}")

    # Upload to S3-compatible object storage
    s3_client = boto3.client("s3")
    s3_client.upload_fileobj(io.BytesIO(response.content), s3_bucket, s3_key)
    return s3_key

@task
def process_ensembl_with_spark(s3_keys: list[str]) -> str:
    """Process Ensembl mapping files with Spark and load into the target table."""
    spark_class = "bio.ferlab.datalake.spark3.publictables.ImportPublicTable"
    spark_config = "config-etl-large"
    table_name = "ensembl_mapping"
    app_name = "etl_import_ensembl_table"

    # Construct spark-submit command
    # Note: In production, this would reference a deployed Spark JAR or container image
    spark_jar_path = os.getenv("SPARK_APP_JAR", "/opt/spark/jars/ferlab-public-tables.jar")

    cmd = [
        "spark-submit",
        f"--conf={spark_config}",
        f"--class={spark_class}",
        f"--name={app_name}",
        f"--conf", f"spark.app.name={app_name}",
        f"--conf", f"table.name={table_name}",
        f"--conf", f"input.paths={','.join(s3_keys)}",
        spark_jar_path
    ]

    # Execute Spark job
    result = subprocess.run(cmd, check=True, capture_output=True, text=True)
    return table_name

@flow(name="etl_import_ensembl")
def etl_import_ensembl():
    """
    ETL pipeline for importing Ensembl genomic data from FTP to object storage and processing with Spark.
    Schedule type: manual (Start date: 2022-01-01)
    Deployment scheduling: Configure a manual trigger in your Prefect deployment or use a cron/schedule block
    if periodic execution is later required.
    """
    types = ["canonical", "ena", "entrez", "refseq", "uniprot"]
    base_url = "http://ftp.ensembl.org/pub/current_tsv/homo_sapiens"
    s3_bucket = os.getenv("S3_BUCKET", "cqgc-dev-app-datalake")
    s3_prefix = "raw/landing/ensembl"

    # Fetch and parse CHECKSUMS file
    checksums_response = requests.get(f"{base_url}/CHECKSUMS")
    checksums_response.raise_for_status()
    checksums = {}
    for line in checksums_response.text.splitlines():
        if line.startswith("#") or not line.strip():
            continue
        parts = line.split()
        if len(parts) >= 2:
            # Map file type to checksum (simplified parsing)
            file_type = parts[1].split(".")[0]
            checksums[file_type] = parts[0]

    # Parallel execution using .submit()
    futures = [
        download_and_upload_ensembl_file.submit(
            type_, base_url, s3_bucket, s3_prefix, checksums
        )
        for type_ in types
    ]

    # Gather results
    s3_keys = [f.result() for f in futures]

    # Process with Spark (depends on all files being uploaded)
    process_ensembl_with_spark(s3_keys)

if __name__ == "__main__":
    etl_import_ensembl()