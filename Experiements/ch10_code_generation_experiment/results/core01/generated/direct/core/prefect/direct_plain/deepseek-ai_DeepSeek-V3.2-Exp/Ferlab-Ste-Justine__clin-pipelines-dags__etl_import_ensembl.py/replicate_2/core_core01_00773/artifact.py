import asyncio
import hashlib
import os
from typing import List, Optional
from prefect import flow, task
from prefect.futures import PrefectFuture
import requests
from prefect_aws import AwsCredentials
from prefect_aws.s3 import S3Bucket
import subprocess
from datetime import datetime

# Define constants
ENSEMBL_FTP_BASE = "http://ftp.ensembl.org/pub/current_tsv/homo_sapiens"
FILE_TYPES = ["canonical", "ena", "entrez", "refseq", "uniprot"]
BUCKET_PREFIX = "raw/landing/ensembl"

@task
def download_checksum_file() -> str:
    """Download the CHECKSUMS file from Ensembl FTP."""
    checksum_url = f"{ENSEMBL_FTP_BASE}/CHECKSUMS"
    response = requests.get(checksum_url)
    response.raise_for_status()
    checksum_content = response.text
    # Save locally for reference
    with open("CHECKSUMS", "w") as f:
        f.write(checksum_content)
    return checksum_content

@task
def get_latest_version(checksum_content: str) -> str:
    """Extract the latest version from the checksum file."""
    # Example line: Homo_sapiens.GRCh38.110.canonical.tsv.gz
    versions = set()
    for line in checksum_content.splitlines():
        if line.strip() and not line.startswith("#"):
            parts = line.split()
            if len(parts) > 1:
                filename = parts[-1]
                if filename.startswith("Homo_sapiens.GRCh38."):
                    # Extract version number
                    version_part = filename.split(".")[2]
                    if version_part.isdigit():
                        versions.add(int(version_part))
    if versions:
        latest_version = max(versions)
        return str(latest_version)
    else:
        raise ValueError("No version found in CHECKSUMS")

@task
def download_ensembl_file(file_type: str, version: str) -> str:
    """Download a specific Ensembl mapping file."""
    filename = f"Homo_sapiens.GRCh38.{version}.{file_type}.tsv.gz"
    url = f"{ENSEMBL_FTP_BASE}/{filename}"
    local_path = f"./{filename}"
    response = requests.get(url, stream=True)
    response.raise_for_status()
    with open(local_path, "wb") as f:
        for chunk in response.iter_content(chunk_size=8192):
            f.write(chunk)
    return local_path

@task
def compute_md5(file_path: str) -> str:
    """Compute MD5 checksum of a file."""
    hash_md5 = hashlib.md5()
    with open(file_path, "rb") as f:
        for chunk in iter(lambda: f.read(4096), b""):
            hash_md5.update(chunk)
    return hash_md5.hexdigest()

@task
def verify_checksum(file_path: str, checksum_content: str) -> bool:
    """Verify file checksum against the CHECKSUMS file."""
    filename = os.path.basename(file_path)
    expected_hash = None
    for line in checksum_content.splitlines():
        if line.strip() and not line.startswith("#"):
            parts = line.split()
            if len(parts) >= 2 and parts[-1] == filename:
                expected_hash = parts[0]
                break
    if expected_hash is None:
        raise ValueError(f"No checksum found for {filename}")
    actual_hash = compute_md5(file_path)
    return actual_hash == expected_hash

@task
def upload_to_s3(file_path: str, file_type: str, version: str) -> str:
    """Upload file to S3-compatible storage."""
    aws_credentials = AwsCredentials.load("aws-creds")
    s3_bucket = S3Bucket(
        bucket_name="cqgc-prod-app-datalake",
        credentials=aws_credentials
    )
    s3_key = f"{BUCKET_PREFIX}/Homo_sapiens.GRCh38.{version}.{file_type}.tsv.gz"
    s3_bucket.upload_from_path(from_path=file_path, to_path=s3_key)
    return s3_key

@task
def run_spark_job(s3_keys: List[str], version: str) -> None:
    """Run Spark job to process Ensembl mapping files."""
    # Construct Spark submit command
    spark_class = "bio.ferlab.datalake.spark3.publictables.ImportPublicTable"
    spark_config = "config-etl-large"
    table_name = "ensembl_mapping"
    app_name = "etl_import_ensembl_table"
    
    # Prepare input paths as comma-separated list
    input_paths = ",".join(s3_keys)
    
    spark_cmd = [
        "spark-submit",
        "--class", spark_class,
        "--master", "k8s://https://kubernetes.default.svc",
        "--deploy-mode", "cluster",
        "--conf", f"spark.kubernetes.namespace=etl",
        "--conf", f"spark.executor.instances=4",
        "--conf", f"spark.executor.memory=8g",
        "--conf", f"spark.driver.memory=4g",
        "--conf", f"spark.sql.warehouse.dir=s3a://cqgc-prod-app-datalake/warehouse",
        "--name", app_name,
        "local:///opt/spark/jars/datalake.jar",
        "--config", spark_config,
        "--steps", "default",
        "--table-name", table_name,
        "--input-paths", input_paths
    ]
    
    # Execute spark-submit command
    result = subprocess.run(spark_cmd, capture_output=True, text=True)
    if result.returncode != 0:
        raise RuntimeError(f"Spark job failed: {result.stderr}")
    print(f"Spark job completed: {result.stdout}")

@task
def send_notification(message: str) -> None:
    """Send notification about pipeline status."""
    # Simple print notification; can be extended to email/Slack/etc.
    print(f"Notification: {message}")
    # Example email placeholder:
    # import smtplib
    # from email.mime.text import MIMEText
    # Implement actual notification if needed

@flow(name="etl_import_ensembl")
def etl_import_ensembl_flow() -> None:
    """Main ETL flow for importing Ensembl genomic data."""
    send_notification("Starting Ensembl ETL pipeline")
    
    # Step 1: Download checksum file
    checksum_content = download_checksum_file()
    version = get_latest_version(checksum_content)
    send_notification(f"Latest Ensembl version detected: {version}")
    
    # Download and process each file type in parallel
    download_futures = []
    for file_type in FILE_TYPES:
        future = download_ensembl_file.submit(file_type, version)
        download_futures.append((file_type, future))
    
    # Verify checksums and upload to S3
    upload_futures = []
    for file_type, download_future in download_futures:
        file_path = download_future.result()
        if verify_checksum(file_path, checksum_content):
            s3_key = upload_to_s3.submit(file_path, file_type, version)
            upload_futures.append(s3_key)
            # Clean up local file after upload
            os.remove(file_path)
        else:
            raise ValueError(f"Checksum verification failed for {file_type}")
    
    # Gather S3 keys
    s3_keys = [future.result() for future in upload_futures]
    
    # Step 2: Run Spark job
    run_spark_job(s3_keys, version)
    
    send_notification("Ensembl ETL pipeline completed successfully")

if __name__ == "__main__":
    # Schedule type: manual
    # Start date: 2022-01-01
    # For scheduling, consider creating a deployment with:
    # prefect deployment build etl_import_ensembl.py:etl_import_ensembl_flow -n ensembl-import --cron "0 2 * * *"
    etl_import_ensembl_flow()