from prefect import flow, task
import requests
import os
import hashlib
import boto3
from pathlib import Path
import subprocess
import time


@task
def download_ensembl_files_and_upload_to_s3():
    """
    Download Ensembl mapping files from FTP, verify checksums, and upload to S3.
    """
    base_url = "http://ftp.ensembl.org/pub/current_tsv/homo_sapiens"
    checksum_url = f"{base_url}/CHECKSUMS"
    types = ["canonical", "ena", "entrez", "refseq", "uniprot"]
    local_dir = Path("ensembl_downloads")
    local_dir.mkdir(exist_ok=True)

    # Download CHECKSUMS
    checksums_file = local_dir / "CHECKSUMS"
    response = requests.get(checksum_url)
    response.raise_for_status()
    with open(checksums_file, "w") as f:
        f.write(response.text)

    # Parse checksums
    checksums = {}
    with open(checksums_file) as f:
        for line in f:
            if line.strip():
                md5, filename = line.strip().split("  ", 1)
                checksums[filename] = md5

    # Download and verify each file
    downloaded_files = []
    for t in types:
        filename = f"Homo_sapiens.GRCh38.{t}.tsv.gz"
        url = f"{base_url}/{filename}"
        local_path = local_dir / filename

        # Download
        response = requests.get(url)
        response.raise_for_status()
        with open(local_path, "wb") as f:
            f.write(response.content)

        # Verify checksum
        if filename in checksums:
            with open(local_path, "rb") as f:
                file_hash = hashlib.md5(f.read()).hexdigest()
            if file_hash != checksums[filename]:
                raise ValueError(f"Checksum mismatch for {filename}")

        downloaded_files.append(str(local_path))

    # Upload to S3
    s3_bucket = os.getenv("S3_BUCKET", "cqgc-dev-app-datalake")
    s3_prefix = "raw/landing/ensembl"
    s3_client = boto3.client("s3")

    uploaded_paths = []
    for file_path in downloaded_files:
        filename = Path(file_path).name
        s3_key = f"{s3_prefix}/{filename}"
        s3_client.upload_file(file_path, s3_bucket, s3_key)
        uploaded_paths.append(f"s3://{s3_bucket}/{s3_key}")

    return uploaded_paths


@task
def run_spark_job(uploaded_files: list):
    """
    Submit a Spark job to process Ensembl files.
    Assumes spark-submit is available in the environment.
    """
    # In a real deployment, this would use a proper Spark submit mechanism
    # (e.g., via Kubernetes, Livy, or EMR). Here we simulate with a subprocess call.

    spark_class = "bio.ferlab.datalake.spark3.publictables.ImportPublicTable"
    app_name = "etl_import_ensembl_table"
    table_name = "ensembl_mapping"
    steps = "default"

    # Build spark-submit command
    cmd = [
        "spark-submit",
        "--class", spark_class,
        "--name", app_name,
        "--conf", "spark.executor.memory=8g",
        "--conf", "spark.driver.memory=4g",
        "etl_import_ensembl.jar",  # assumed JAR name
        "--table-name", table_name,
        "--steps", steps,
    ]
    # Add input paths
    for path in uploaded_files:
        cmd.extend(["--input", path])

    # Run Spark job
    result = subprocess.run(cmd, capture_output=True, text=True)
    if result.returncode != 0:
        raise RuntimeError(f"Spark job failed: {result.stderr}")

    return f"Table {table_name} loaded successfully"


@flow(name="etl_import_ensembl")
def etl_import_ensembl():
    """
    ETL pipeline for importing Ensembl genomic data from FTP to object storage and processing with Spark.
    """
    uploaded_files = download_ensembl_files_and_upload_to_s3()
    run_spark_job(uploaded_files)


if __name__ == "__main__":
    # For manual execution. For scheduling, deploy with:
    # prefect deployment build etl_import_ensembl.py:etl_import_ensembl -n etl_import_ensembl_deployment
    # and set schedule via Prefect UI or CLI (though pipeline is marked as manual)
    etl_import_ensembl()