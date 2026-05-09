import asyncio
from typing import List
from prefect import flow, task
from prefect.futures import PrefectFuture
import requests
import boto3
from botocore.exceptions import ClientError
import hashlib
import os
from datetime import datetime

# Constants
ENSEMBL_FTP_BASE = "http://ftp.ensembl.org/pub/current_tsv/homo_sapiens"
FILE_TYPES = ["canonical", "ena", "entrez", "refseq", "uniprot"]
BUCKET_NAME = "cqgc-{env}-app-datalake"  # Replace {env} with actual environment
BUCKET_PREFIX = "raw/landing/ensembl/"

@task
def download_checksums() -> str:
    """Download the checksums file from Ensembl FTP."""
    checksums_url = f"{ENSEMBL_FTP_BASE}/CHECKSUMS"
    response = requests.get(checksums_url)
    response.raise_for_status()
    return response.text

@task
def get_latest_version(checksums_content: str) -> str:
    """Extract the latest version from checksums file."""
    lines = checksums_content.splitlines()
    for line in lines:
        if "Homo_sapiens.GRCh38" in line and any(f".{ft}." in line for ft in FILE_TYPES):
            # Extract version from filename pattern
            parts = line.split()
            filename = parts[-1]
            version_part = filename.split('.')[2]
            return version_part
    raise ValueError("Version not found in checksums")

@task
def download_ensembl_file(file_type: str, version: str) -> str:
    """Download a specific Ensembl file type."""
    filename = f"Homo_sapiens.GRCh38.{version}.{file_type}.tsv.gz"
    url = f"{ENSEMBL_FTP_BASE}/{filename}"
    local_path = f"/tmp/{filename}"
    
    response = requests.get(url)
    response.raise_for_status()
    
    with open(local_path, 'wb') as f:
        f.write(response.content)
    
    return local_path

@task
def upload_to_s3(local_path: str, file_type: str, version: str) -> str:
    """Upload file to S3-compatible storage."""
    s3_client = boto3.client('s3')
    filename = os.path.basename(local_path)
    s3_key = f"{BUCKET_PREFIX}{filename}"
    
    try:
        s3_client.upload_file(local_path, BUCKET_NAME, s3_key)
        return s3_key
    except ClientError as e:
        raise Exception(f"Failed to upload {filename} to S3: {e}")

@task
def process_with_spark(s3_path: str, file_type: str) -> bool:
    """Placeholder for Spark processing task."""
    # In practice, this would trigger a Spark job using Prefect's Spark integration
    # or subprocess to run spark-submit
    print(f"Processing {s3_path} with Spark for {file_type}")
    return True

@flow
def etl_import_ensembl():
    """Main ETL flow for importing Ensembl data."""
    # Download and parse checksums to get latest version
    checksums = download_checksums()
    version = get_latest_version(checksums)
    
    # Download and upload all file types in parallel
    download_futures: List[PrefectFuture] = []
    upload_futures: List[PrefectFuture] = []
    
    for file_type in FILE_TYPES:
        local_file = download_ensembl_file.submit(file_type, version)
        download_futures.append(local_file)
        
        s3_key = upload_to_s3.submit(local_file, file_type, version, wait_for=[local_file])
        upload_futures.append(s3_key)
    
    # Wait for all uploads to complete
    s3_paths = [f.result() for f in upload_futures]
    
    # Process all files with Spark in parallel
    spark_futures = []
    for s3_path, file_type in zip(s3_paths, FILE_TYPES):
        spark_result = process_with_spark.submit(s3_path, file_type, wait_for=[s3_path])
        spark_futures.append(spark_result)
    
    # Wait for all Spark processing to complete
    spark_results = [f.result() for f in spark_futures]
    
    if all(spark_results):
        print("All Spark processing completed successfully")
    else:
        raise Exception("Some Spark processing jobs failed")

if __name__ == "__main__":
    # Manual execution - no schedule defined
    etl_import_ensembl()