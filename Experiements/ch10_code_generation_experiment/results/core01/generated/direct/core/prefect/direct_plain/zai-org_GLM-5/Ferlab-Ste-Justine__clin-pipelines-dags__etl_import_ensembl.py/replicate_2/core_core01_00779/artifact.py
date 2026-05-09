"""
ETL Pipeline for importing Ensembl genomic data from FTP to object storage
and processing with Spark.

Pipeline ID: Ferlab-Ste-Justine__clin-pipelines-dags__etl_import_ensembl.py
"""

import os
import hashlib
import tempfile
import subprocess
from typing import List, Dict, Optional
from datetime import datetime

import requests
import boto3
from botocore.exceptions import ClientError

from prefect import flow, task, get_run_logger


# Configuration constants
ENSEMBL_FTP_BASE_URL = "http://ftp.ensembl.org/pub/current_tsv/homo_sapiens"
S3_BUCKET_TEMPLATE = "cqgc-{env}-app-datalake"
S3_PREFIX = "raw/landing/ensembl/"
MAPPING_TYPES = ["canonical", "ena", "entrez", "refseq", "uniprot"]
GRCH_VERSION = "GRCh38"

# Spark configuration
SPARK_CLASS = "bio.ferlab.datalake.spark3.publictables.ImportPublicTable"
SPARK_CONFIG = "config-etl-large"
TABLE_NAME = "ensembl_mapping"
SPARK_APP_NAME = "etl_import_ensembl_table"


@task(retries=3, retry_delay_seconds=60)
def download_checksums(base_url: str) -> Dict[str, str]:
    """
    Download and parse the CHECKSUMS file from Ensembl FTP.
    
    Returns a dictionary mapping filenames to their expected MD5 checksums.
    """
    logger = get_run_logger()
    checksums_url = f"{base_url}/CHECKSUMS"
    
    logger.info(f"Downloading checksums from {checksums_url}")
    response = requests.get(checksums_url, timeout=300)
    response.raise_for_status()
    
    checksums = {}
    for line in response.text.splitlines():
        parts = line.strip().split()
        if len(parts) >= 2:
            md5_hash = parts[0]
            filename = parts[-1]
            checksums[filename] = md5_hash
    
    logger.info(f"Parsed {len(checksums)} checksum entries")
    return checksums


@task(retries=3, retry_delay_seconds=60)
def download_ensembl_file(
    base_url: str,
    filename: str,
    expected_md5: str,
    download_dir: str
) -> str:
    """
    Download a single Ensembl mapping file and verify its MD5 checksum.
    
    Returns the local path to the downloaded file.
    """
    logger = get_run_logger()
    url = f"{base_url}/{filename}"
    local_path = os.path.join(download_dir, filename)
    
    logger.info(f"Downloading {url}")
    response = requests.get(url, timeout=600, stream=True)
    response.raise_for_status()
    
    md5_hash = hashlib.md5()
    with open(local_path, 'wb') as f:
        for chunk in response.iter_content(chunk_size=8192):
            f.write(chunk)
            md5_hash.update(chunk)
    
    actual_md5 = md5_hash.hexdigest()
    if actual_md5 != expected_md5:
        os.remove(local_path)
        raise ValueError(
            f"Checksum mismatch for {filename}: "
            f"expected {expected_md5}, got {actual_md5}"
        )
    
    logger.info(f"Successfully downloaded and verified {filename}")
    return local_path


@task
def check_for_new_version(
    bucket_name: str,
    s3_key: str,
    local_md5: str
) -> bool:
    """
    Check if a new version of the file exists by comparing checksums.
    
    Returns True if the file is new or changed, False otherwise.
    """
    logger = get_run_logger()
    s3_client = boto3.client('s3')
    
    try:
        response = s3_client.head_object(Bucket=bucket_name, Key=s3_key)
        existing_md5 = response.get('ETag', '').strip('"')
        
        if existing_md5 == local_md5:
            logger.info(f"File {s3_key} already exists with matching checksum")
            return False
    except ClientError as e:
        if e.response['Error']['Code'] == '404':
            logger.info(f"File {s3_key} does not exist in S3")
            return True
        raise
    
    logger.info(f"File {s3_key} has different checksum, will upload new version")
    return True


@task(retries=3, retry_delay_seconds=30)
def upload_to_s3(
    local_path: str,
    bucket_name: str,
    s3_key: str
) -> str:
    """
    Upload a file to S3 object storage.
    
    Returns the S3 URI of the uploaded file.
    """
    logger = get_run_logger()
    s3_client = boto3.client('s3')
    
    logger.info(f"Uploading {local_path} to s3://{bucket_name}/{s3_key}")
    s3_client.upload_file(local_path, bucket_name, s3_key)
    
    s3_uri = f"s3://{bucket_name}/{s3_key}"
    logger.info(f"Successfully uploaded to {s3_uri}")
    return s3_uri


@task
def construct_filename(mapping_type: str, version: str) -> str:
    """
    Construct the Ensembl filename for a given mapping type and version.
    """
    return f"Homo_sapiens.{GRCH_VERSION}.{version}.{mapping_type}.tsv.gz"


@task(retries=2, retry_delay_seconds=120)
def run_spark_job(
    s3_input_paths: List[str],
    spark_class: str,
    spark_config: str,
    table_name: str,
    app_name: str,
    env: str
) -> str:
    """
    Submit a Spark job to process Ensembl mapping files.
    
    Uses spark-submit to run the ETL job on Kubernetes.
    Mechanism: shell_command (spark-submit)
    """
    logger = get_run_logger()
    
    input_paths_str = ",".join(s3_input_paths)
    
    spark_submit_cmd = [
        "spark-submit",
        "--class", spark_class,
        "--master", "k8s://https://kubernetes.default.svc",
        "--conf", f"spark.app.name={app_name}",
        "--conf", f"spark.kubernetes.config={spark_config}",
        "--conf", f"spark.sql.table.name={table_name}",
        "--conf", f"spark.input.paths={input_paths_str}",
        "--conf", f"spark.env={env}",
        "/opt/spark/jars/etl-jobs.jar"
    ]
    
    logger.info(f"Submitting Spark job: {app_name}")
    logger.info(f"Command: {' '.join(spark_submit_cmd)}")
    
    result = subprocess.run(
        spark_submit_cmd,
        capture_output=True,
        text=True,
        timeout=3600
    )
    
    if result.returncode != 0:
        logger.error(f"Spark job failed: {result.stderr}")
        raise RuntimeError(f"Spark job failed with return code {result.returncode}")
    
    logger.info(f"Spark job completed successfully")
    return f"Table {table_name} updated successfully"


@task
def process_file_upload(
    base_url: str,
    filename: str,
    checksums: Dict[str, str],
    download_dir: str,
    bucket_name: str,
    skip_if_exists: bool
) -> Optional[str]:
    """
    Process a single file: download, verify, check version, and upload.
    
    Returns the S3 URI if uploaded, None if skipped.
    """
    logger = get_run_logger()
    
    expected_md5 = checksums.get(filename)
    if not expected_md5:
        logger.warning(f"No checksum found for {filename}, skipping")
        return None
    
    local_path = download_ensembl_file(
        base_url=base_url,
        filename=filename,
        expected_md5=expected_md5,
        download_dir=download_dir
    )
    
    s3_key = f"{S3_PREFIX}{filename}"
    
    if skip_if_exists:
        with open(local_path, 'rb') as f:
            file_md5 = hashlib.md5(f.read()).hexdigest()
        
        is_new = check_for_new_version(
            bucket_name=bucket_name,
            s3_key=s3_key,
            local_md5=file_md5
        )
        
        if not is_new:
            return f"s3://{bucket_name}/{s3_key}"
    
    s3_uri = upload_to_s3(
        local_path=local_path,
        bucket_name=bucket_name,
        s3_key=s3_key
    )
    
    return s3_uri


@flow(
    name="etl_import_ensembl",
    description="ETL pipeline for importing Ensembl genomic data from FTP to object storage",
)
def etl_import_ensembl(
    ensembl_version: str = "110",
    env: str = "dev",
    mapping_types: Optional[List[str]] = None,
    skip_upload_if_exists: bool = True
) -> Dict[str, str]:
    """
    Main ETL flow for importing Ensembl mapping data.
    
    Steps:
    1. Download Ensembl mapping files from FTP, check for new versions,
       and upload to object storage (file -> file)
    2. Process Ensembl mapping files with Spark and load into
       structured table (file -> table)
    
    Args:
        ensembl_version: Ensembl release version (e.g., "110")
        env: Environment name for S3 bucket (dev, staging, prod)
        mapping_types: List of mapping types to process
        skip_upload_if_exists: Whether to skip upload if file already exists
    
    Returns:
        Dictionary with processing results
    """
    logger = get_run_logger()
    
    if mapping_types is None:
        mapping_types = MAPPING_TYPES.copy()
    
    logger.info(f"Starting Ensembl ETL import for version {ensembl_version}")
    logger.info(f"Mapping types to process: {mapping_types}")
    
    bucket_name = S3_BUCKET_TEMPLATE.format(env=env)
    
    with tempfile.TemporaryDirectory() as download_dir:
        # Step 1: Download checksums
        checksums = download_checksums(base_url=ENSEMBL_FTP_BASE_URL)
        
        # Step 2: Process files in parallel using submit()
        file_futures = []
        for mapping_type in mapping_types:
            filename = construct_filename(
                mapping_type=mapping_type,
                version=ensembl_version
            )
            
            future = process_file_upload.submit(
                base_url=ENSEMBL_FTP_BASE_URL,
                filename=filename,
                checksums=checksums,
                download_dir=download_dir,
                bucket_name=bucket_name,
                skip_if_exists=skip_upload_if_exists
            )
            file_futures.append(future)
        
        # Gather results from parallel uploads
        s3_uris = []
        for future in file_futures:
            result = future.result()
            if result:
                s3_uris.append(result)
        
        logger.info(f"Processed {len(s3_uris)} files to S3")
        
        # Step 3: Run Spark job to process files (depends on file uploads)
        if s3_uris:
            spark_result = run_spark_job(
                s3_input_paths=s3_uris,
                spark_class=SPARK_CLASS,
                spark_config=SPARK_CONFIG,
                table_name=TABLE_NAME,
                app_name=SPARK_APP_NAME,
                env=env
            )
        else:
            spark_result = "No files to process"
            logger.warning("No files were uploaded, skipping Spark job")
        
        return {
            "status": "success",
            "files_processed": len(s3_uris),
            "spark_result": spark_result,
            "table_name": TABLE_NAME,
            "ensembl_version": ensembl_version,
            "execution_date": datetime.utcnow().isoformat()
        }


if __name__ == '__main__':
    # Local execution entry point
    # For deployment scheduling (manual schedule):
    # prefect deployment build etl_import_ensembl.py:etl_import_ensembl \
    #     -n "ensembl-import-manual" \
    #     --apply
    # Then trigger manually via: prefect deployment run "etl_import_ensembl/ensembl-import-manual"
    result = etl_import_ensembl(
        ensembl_version="110",
        env="dev"
    )
    print(f"Pipeline completed: {result}")