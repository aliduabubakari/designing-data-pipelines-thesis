import asyncio
from typing import List
from prefect import flow, task
from prefect.futures import PrefectFuture
import requests
import boto3
from botocore.exceptions import ClientError
import hashlib
import os
from prefect.tasks import task_input_hash
from datetime import datetime, timedelta

# Note: For production deployment, consider using Prefect's scheduling capabilities
# Example: @flow(schedule=IntervalSchedule(interval=timedelta(days=1)))

@task(cache_key_fn=task_input_hash, retries=2)
def download_ensembl_file(file_type: str, base_url: str) -> str:
    """Download Ensembl mapping file from FTP."""
    filename = f"Homo_sapiens.GRCh38.current.{file_type}.tsv.gz"
    url = f"{base_url}/{filename}"
    
    try:
        response = requests.get(url, timeout=30)
        response.raise_for_status()
        
        local_path = f"/tmp/{filename}"
        with open(local_path, 'wb') as f:
            f.write(response.content)
            
        return local_path
    except requests.RequestException as e:
        raise Exception(f"Failed to download {filename}: {e}")

@task(cache_key_fn=task_input_hash, retries=2)
def download_checksums(base_url: str) -> str:
    """Download checksums file from Ensembl FTP."""
    url = f"{base_url}/CHECKSUMS"
    
    try:
        response = requests.get(url, timeout=30)
        response.raise_for_status()
        
        local_path = "/tmp/CHECKSUMS"
        with open(local_path, 'w') as f:
            f.write(response.text)
            
        return local_path
    except requests.RequestException as e:
        raise Exception(f"Failed to download CHECKSUMS: {e}")

@task(cache_key_fn=task_input_hash, retries=2)
def verify_file_checksum(file_path: str, checksum_path: str) -> bool:
    """Verify file against checksum from CHECKSUMS file."""
    filename = os.path.basename(file_path)
    
    with open(checksum_path, 'r') as f:
        checksums = f.readlines()
    
    expected_checksum = None
    for line in checksums:
        if filename in line:
            parts = line.split()
            if len(parts) >= 2:
                expected_checksum = parts[0]
                break
    
    if not expected_checksum:
        raise Exception(f"No checksum found for {filename} in CHECKSUMS")
    
    with open(file_path, 'rb') as f:
        file_data = f.read()
        actual_checksum = hashlib.md5(file_data).hexdigest()
    
    return actual_checksum == expected_checksum

@task(cache_key_fn=task_input_hash, retries=2)
def upload_to_s3(file_path: str, bucket_name: str, s3_key: str) -> str:
    """Upload file to S3-compatible storage."""
    # In production, use Prefect secrets for credentials
    s3_client = boto3.client('s3')
    
    try:
        s3_client.upload_file(file_path, bucket_name, s3_key)
        return f"s3://{bucket_name}/{s3_key}"
    except ClientError as e:
        raise Exception(f"Failed to upload {file_path} to S3: {e}")

@task(cache_key_fn=task_input_hash, retries=2)
def run_spark_job(input_paths: List[str], table_name: str) -> str:
    """Run Spark job to process Ensembl mapping files."""
    # This is a placeholder for actual Spark submission
    # In production, use Prefect's Spark integration or subprocess to submit Spark job
    print(f"Running Spark job for table {table_name} with inputs: {input_paths}")
    return f"Successfully loaded {table_name}"

@flow
def etl_import_ensembl():
    """ETL pipeline for importing Ensembl genomic data."""
    base_url = "http://ftp.ensembl.org/pub/current_tsv/homo_sapiens"
    bucket_name = "cqgc-prod-app-datalake"  # Use appropriate environment
    file_types = ["canonical", "ena", "entrez", "refseq", "uniprot"]
    
    # Download checksums file
    checksum_path = download_checksums(base_url)
    
    # Download and process files in parallel
    download_futures: List[PrefectFuture] = []
    for file_type in file_types:
        future = download_ensembl_file.submit(file_type, base_url)
        download_futures.append(future)
    
    downloaded_files = [future.result() for future in download_futures]
    
    # Verify checksums and upload to S3
    upload_futures: List[PrefectFuture] = []
    for file_path in downloaded_files:
        # Verify checksum
        is_valid = verify_file_checksum(file_path, checksum_path)
        if not is_valid:
            raise Exception(f"Checksum verification failed for {file_path}")
        
        # Upload to S3
        filename = os.path.basename(file_path)
        s3_key = f"raw/landing/ensembl/{filename}"
        future = upload_to_s3.submit(file_path, bucket_name, s3_key)
        upload_futures.append(future)
    
    s3_paths = [future.result() for future in upload_futures]
    
    # Run Spark job
    spark_result = run_spark_job(s3_paths, "ensembl_mapping")
    print(spark_result)

if __name__ == "__main__":
    etl_import_ensembl()