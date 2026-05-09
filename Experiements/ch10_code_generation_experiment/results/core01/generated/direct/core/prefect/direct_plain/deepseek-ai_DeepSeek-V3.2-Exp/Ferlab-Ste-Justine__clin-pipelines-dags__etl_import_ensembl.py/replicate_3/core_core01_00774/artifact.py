from prefect import flow, task
from prefect.tasks import task_input_hash
from datetime import timedelta
import requests
import hashlib
import os
import subprocess
from typing import List, Dict
import boto3
from botocore.exceptions import ClientError
from prefect.futures import PrefectFuture
from prefect import get_run_logger

@task(cache_key_fn=task_input_hash, cache_expiration=timedelta(hours=1))
def download_checksums(url: str) -> str:
    """Download the CHECKSUMS file from Ensembl FTP."""
    logger = get_run_logger()
    checksums_url = f"{url}/CHECKSUMS"
    logger.info(f"Downloading checksums from {checksums_url}")
    response = requests.get(checksums_url)
    response.raise_for_status()
    return response.text

@task(cache_key_fn=task_input_hash, cache_expiration=timedelta(hours=1))
def get_latest_version(checksums_content: str) -> str:
    """Extract the latest version from CHECKSUMS file."""
    logger = get_run_logger()
    lines = checksums_content.split('\n')
    version = None
    for line in lines:
        if 'Homo_sapiens.GRCh38.' in line and '.canonical.tsv.gz' in line:
            parts = line.split('Homo_sapiens.GRCh38.')
            if len(parts) > 1:
                version_part = parts[1].split('.canonical.tsv.gz')[0]
                version = version_part
                break
    if version:
        logger.info(f"Detected Ensembl version: {version}")
        return version
    else:
        raise ValueError("Could not determine Ensembl version from CHECKSUMS")

@task(retries=3, retry_delay_seconds=10)
def download_ensembl_file(url: str, file_type: str, version: str) -> str:
    """Download a specific Ensembl mapping file."""
    logger = get_run_logger()
    filename = f"Homo_sapiens.GRCh38.{version}.{file_type}.tsv.gz"
    file_url = f"{url}/{filename}"
    logger.info(f"Downloading {file_type} file from {file_url}")
    
    response = requests.get(file_url, stream=True)
    response.raise_for_status()
    
    local_path = f"/tmp/{filename}"
    with open(local_path, 'wb') as f:
        for chunk in response.iter_content(chunk_size=8192):
            f.write(chunk)
    
    logger.info(f"Downloaded {filename} to {local_path}")
    return local_path

@task
def calculate_md5(file_path: str) -> str:
    """Calculate MD5 checksum of a file."""
    logger = get_run_logger()
    hash_md5 = hashlib.md5()
    with open(file_path, "rb") as f:
        for chunk in iter(lambda: f.read(4096), b""):
            hash_md5.update(chunk)
    md5_hash = hash_md5.hexdigest()
    logger.info(f"Calculated MD5 for {file_path}: {md5_hash}")
    return md5_hash

@task
def verify_checksum(file_path: str, filename: str, checksums_content: str) -> bool:
    """Verify file checksum against CHECKSUMS file."""
    logger = get_run_logger()
    calculated_md5 = calculate_md5(file_path)
    
    lines = checksums_content.split('\n')
    for line in lines:
        if filename in line:
            parts = line.split()
            if len(parts) >= 2:
                expected_md5 = parts[0]
                if calculated_md5 == expected_md5:
                    logger.info(f"Checksum verified for {filename}")
                    return True
                else:
                    logger.error(f"Checksum mismatch for {filename}. Expected: {expected_md5}, Got: {calculated_md5}")
                    return False
    
    logger.warning(f"No checksum found for {filename} in CHECKSUMS")
    return False

@task
def upload_to_s3(file_path: str, file_type: str, version: str) -> str:
    """Upload file to S3-compatible storage."""
    logger = get_run_logger()
    
    s3_bucket = "cqgc-prod-app-datalake"
    s3_key = f"raw/landing/ensembl/Homo_sapiens.GRCh38.{file_type}.tsv.gz"
    
    logger.info(f"Uploading {file_path} to s3://{s3_bucket}/{s3_key}")
    
    try:
        s3_client = boto3.client(
            's3',
            endpoint_url=os.getenv('S3_ENDPOINT', 'https://s3.amazonaws.com'),
            aws_access_key_id=os.getenv('AWS_ACCESS_KEY_ID'),
            aws_secret_access_key=os.getenv('AWS_SECRET_ACCESS_KEY')
        )
        
        s3_client.upload_file(file_path, s3_bucket, s3_key)
        logger.info(f"Successfully uploaded to s3://{s3_bucket}/{s3_key}")
        
        return f"s3://{s3_bucket}/{s3_key}"
        
    except ClientError as e:
        logger.error(f"Failed to upload to S3: {e}")
        raise
    except Exception as e:
        logger.error(f"Unexpected error during S3 upload: {e}")
        raise

@task
def check_s3_exists(s3_path: str) -> bool:
    """Check if file already exists in S3."""
    logger = get_run_logger()
    
    try:
        s3_bucket = "cqgc-prod-app-datalake"
        s3_key = s3_path.replace(f"s3://{s3_bucket}/", "")
        
        s3_client = boto3.client(
            's3',
            endpoint_url=os.getenv('S3_ENDPOINT', 'https://s3.amazonaws.com'),
            aws_access_key_id=os.getenv('AWS_ACCESS_KEY_ID'),
            aws_secret_access_key=os.getenv('AWS_SECRET_ACCESS_KEY')
        )
        
        s3_client.head_object(Bucket=s3_bucket, Key=s3_key)
        logger.info(f"File already exists in S3: {s3_path}")
        return True
        
    except ClientError as e:
        if e.response['Error']['Code'] == '404':
            logger.info(f"File does not exist in S3: {s3_path}")
            return False
        else:
            logger.error(f"Error checking S3 existence: {e}")
            raise

@task
def run_spark_job(file_types: List[str], version: str) -> bool:
    """Run Spark job to process Ensembl mapping files."""
    logger = get_run_logger()
    
    spark_class = "bio.ferlab.datalake.spark3.publictables.ImportPublicTable"
    spark_config = "config-etl-large"
    table_name = "ensembl_mapping"
    steps = "default"
    app_name = "etl_import_ensembl_table"
    
    s3_paths = []
    for file_type in file_types:
        s3_path = f"s3://cqgc-prod-app-datalake/raw/landing/ensembl/Homo_sapiens.GRCh38.{file_type}.tsv.gz"
        s3_paths.append(s3_path)
    
    logger.info(f"Running Spark job with class: {spark_class}")
    logger.info(f"Processing files: {s3_paths}")
    
    try:
        spark_submit_cmd = [
            "spark-submit",
            "--master", "k8s://https://kubernetes.default.svc",
            "--deploy-mode", "cluster",
            "--conf", f"spark.kubernetes.namespace=etl",
            "--conf", f"spark.kubernetes.container.image=ghcr.io/ferlab-bio/cqgc-etl:latest",
            "--conf", f"spark.kubernetes.driver.pod.name=etl-import-ensembl-driver",
            "--class", spark_class,
            "--name", app_name,
            "local:///opt/spark/jars/cqgc-etl.jar",
            "--config", spark_config,
            "--steps", steps,
            "--table-name", table_name,
            "--paths", ",".join(s3_paths)
        ]
        
        logger.info(f"Executing Spark command: {' '.join(spark_submit_cmd)}")
        
        result = subprocess.run(
            spark_submit_cmd,
            capture_output=True,
            text=True,
            check=True
        )
        
        logger.info(f"Spark job completed successfully")
        logger.info(f"Spark output: {result.stdout}")
        
        if result.stderr:
            logger.warning(f"Spark stderr: {result.stderr}")
        
        return True
        
    except subprocess.CalledProcessError as e:
        logger.error(f"Spark job failed with exit code {e.returncode}")
        logger.error(f"Spark stderr: {e.stderr}")
        logger.error(f"Spark stdout: {e.stdout}")
        raise
    except Exception as e:
        logger.error(f"Unexpected error running Spark job: {e}")
        raise

@flow(name="etl_import_ensembl", log_prints=True)
def etl_import_ensembl_flow():
    """ETL pipeline for importing Ensembl genomic data from FTP to object storage and processing with Spark."""
    logger = get_run_logger()
    
    # Pipeline parameters
    ensembl_ftp_url = "http://ftp.ensembl.org/pub/current_tsv/homo_sapiens"
    file_types = ["canonical", "ena", "entrez", "refseq", "uniprot"]
    
    logger.info("Starting Ensembl ETL pipeline")
    
    # Step 1: Download and process checksums
    checksums_content = download_checksums(ensembl_ftp_url)
    version = get_latest_version(checksums_content)
    
    # Process each file type in parallel
    download_futures = []
    upload_futures = []
    
    for file_type in file_types:
        # Download file
        local_file = download_ensembl_file.submit(ensembl_ftp_url, file_type, version)
        download_futures.append(local_file)
        
        # Verify checksum
        filename = f"Homo_sapiens.GRCh38.{version}.{file_type}.tsv.gz"
        checksum_verified = verify_checksum.submit(local_file, filename, checksums_content)
        
        # Check if file already exists in S3
        s3_path = f"s3://cqgc-prod-app-datalake/raw/landing/ensembl/Homo_sapiens.GRCh38.{file_type}.tsv.gz"
        file_exists = check_s3_exists.submit(s3_path)
        
        # Upload to S3 if checksum verified and file doesn't exist
        upload_result = upload_to_s3.submit(
            local_file,
            file_type,
            version,
            wait_for=[local_file, checksum_verified, file_exists]
        )
        upload_futures.append(upload_result)
    
    # Wait for all uploads to complete
    all_uploads_complete = all([future.result() for future in upload_futures])
    
    if all_uploads_complete:
        logger.info("All files successfully downloaded and uploaded to S3")
        
        # Step 2: Process with Spark
        spark_success = run_spark_job(file_types, version)
        
        if spark_success:
            logger.info("Ensembl ETL pipeline completed successfully")
        else:
            logger.error("Spark job failed")
            raise Exception("Spark job failed")
    else:
        logger.error("Some file downloads/uploads failed")
        raise Exception("File download/upload failed")

if __name__ == "__main__":
    # Schedule type: manual
    # Start date: 2022-01-01
    # For scheduling, create a deployment with: prefect deployment build etl_import_ensembl.py:etl_import_ensembl_flow
    etl_import_ensembl_flow()