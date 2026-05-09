"""
ETL Pipeline: Import Ensembl genomic data from FTP to object storage and process with Spark.
Pipeline ID: Ferlab-Ste-Justine__clin-pipelines-dags__etl_import_ensembl.py
"""

from prefect import flow, task
from typing import List, Dict, Optional
from pathlib import Path
import os
import hashlib
import subprocess
import boto3
import requests
from concurrent.futures import wait
import tempfile


@task(retries=3, retry_delay_seconds=60)
def download_ensembl_checksums(base_url: str) -> str:
    """
    Download CHECKSUMS file from Ensembl FTP server.
    
    Args:
        base_url: Base URL for Ensembl TSV files
        
    Returns:
        Content of CHECKSUMS file
    """
    checksums_url = f"{base_url}/CHECKSUMS"
    response = requests.get(checksums_url, timeout=300)
    response.raise_for_status()
    return response.text


@task(retries=3, retry_delay_seconds=60)
def download_ensembl_mapping_file(
    base_url: str,
    file_type: str,
    version: str,
    download_dir: str
) -> Dict[str, str]:
    """
    Download a specific Ensembl mapping file from FTP.
    
    Args:
        base_url: Base URL for Ensembl TSV files
        file_type: Type of mapping file (canonical, ena, entrez, refseq, uniprot)
        version: Ensembl version (e.g., "110")
        download_dir: Local directory to store downloaded files
        
    Returns:
        Dictionary with file path and file type
    """
    filename = f"Homo_sapiens.GRCh38.{version}.{file_type}.tsv.gz"
    url = f"{base_url}/{filename}"
    local_path = os.path.join(download_dir, filename)
    
    response = requests.get(url, timeout=600, stream=True)
    response.raise_for_status()
    
    with open(local_path, 'wb') as f:
        for chunk in response.iter_content(chunk_size=8192):
            f.write(chunk)
    
    return {"file_path": local_path, "file_type": file_type}


@task
def verify_md5_checksum(file_path: str, checksums_content: str) -> bool:
    """
    Verify MD5 checksum of downloaded file against CHECKSUMS file.
    
    Args:
        file_path: Path to downloaded file
        checksums_content: Content of CHECKSUMS file
        
    Returns:
        True if checksum matches, raises exception otherwise
    """
    filename = os.path.basename(file_path)
    
    # Parse CHECKSUMS file to find expected checksum
    expected_checksum = None
    for line in checksums_content.split('\n'):
        if filename in line:
            parts = line.strip().split()
            if len(parts) >= 1:
                expected_checksum = parts[0]
                break
    
    if expected_checksum is None:
        # If checksum not found, skip verification (log warning)
        print(f"Warning: No checksum found for {filename}, skipping verification")
        return True
    
    # Calculate actual MD5 checksum
    md5_hash = hashlib.md5()
    with open(file_path, 'rb') as f:
        for chunk in iter(lambda: f.read(8192), b''):
            md5_hash.update(chunk)
    actual_checksum = md5_hash.hexdigest()
    
    if actual_checksum != expected_checksum:
        raise ValueError(
            f"Checksum mismatch for {filename}: "
            f"expected {expected_checksum}, got {actual_checksum}"
        )
    
    return True


@task(retries=3, retry_delay_seconds=30)
def upload_to_s3(
    file_path: str,
    bucket_name: str,
    s3_key: str,
    endpoint_url: Optional[str] = None
) -> str:
    """
    Upload file to S3-compatible object storage.
    
    Args:
        file_path: Local path to file
        bucket_name: S3 bucket name
        s3_key: Destination key in S3
        endpoint_url: Optional custom S3 endpoint URL
        
    Returns:
        S3 URI of uploaded file
    """
    s3_client = boto3.client('s3', endpoint_url=endpoint_url)
    
    s3_client.upload_file(file_path, bucket_name, s3_key)
    
    return f"s3://{bucket_name}/{s3_key}"


@task
def run_spark_import_job(
    spark_class: str,
    spark_config: str,
    table_name: str,
    input_path: str,
    app_name: str,
    spark_steps: str = "default"
) -> str:
    """
    Run Spark job to process Ensembl mapping files and load into table.
    
    Uses spark-submit to execute the import job on Kubernetes.
    
    Args:
        spark_class: Main Spark application class
        spark_config: Spark configuration identifier
        table_name: Target table name
        input_path: Input path in S3
        app_name: Spark application name
        spark_steps: Processing steps configuration
        
    Returns:
        Status message indicating completion
    """
    spark_submit_cmd = [
        "spark-submit",
        "--class", spark_class,
        "--master", "k8s://https://kubernetes.default.svc:443",
        "--deploy-mode", "cluster",
        "--conf", f"spark.app.name={app_name}",
        "--conf", f"spark.kubernetes.container.image=spark:latest",
        "--conf", f"spark.hadoop.fs.s3a.endpoint={os.getenv('S3_ENDPOINT', 's3.amazonaws.com')}",
        "--conf", "spark.hadoop.fs.s3a.path.style.access=true",
        "--conf", "spark.hadoop.fs.s3a.impl=org.apache.hadoop.fs.s3a.S3AFileSystem",
        "--files", f"{spark_config}",
        "/opt/spark/jars/datalake-etl.jar",
        "--table", table_name,
        "--input", input_path,
        "--steps", spark_steps
    ]
    
    result = subprocess.run(
        spark_submit_cmd,
        capture_output=True,
        text=True,
        timeout=3600
    )
    
    if result.returncode != 0:
        raise RuntimeError(
            f"Spark job failed with return code {result.returncode}: {result.stderr}"
        )
    
    return f"Successfully loaded table {table_name}"


@task
def check_for_new_version(
    base_url: str,
    current_version: str
) -> Dict[str, str]:
    """
    Check if a new Ensembl version is available.
    
    Args:
        base_url: Base URL for Ensembl TSV files
        current_version: Currently known version
        
    Returns:
        Dictionary with version info and whether update is needed
    """
    # Fetch the directory listing or version file
    version_url = f"{base_url.rsplit('/current_tsv', 1)[0]}/current_VERSION"
    
    try:
        response = requests.get(version_url, timeout=30)
        if response.status_code == 200:
            latest_version = response.text.strip()
        else:
            # Fallback: extract version from current_tsv path
            latest_version = current_version
    except requests.RequestException:
        latest_version = current_version
    
    update_needed = latest_version != current_version
    
    return {
        "current_version": current_version,
        "latest_version": latest_version,
        "update_needed": update_needed
    }


@flow(name="etl_import_ensembl")
def etl_import_ensembl(
    ensembl_version: str = "110",
    file_types: List[str] = None,
    base_url: str = "http://ftp.ensembl.org/pub/current_tsv/homo_sapiens",
    bucket_name: str = "cqgc-prod-app-datalake",
    s3_prefix: str = "raw/landing/ensembl",
    s3_endpoint: Optional[str] = None,
    spark_class: str = "bio.ferlab.datalake.spark3.publictables.ImportPublicTable",
    spark_config: str = "config-etl-large",
    table_name: str = "ensembl_mapping",
    app_name: str = "etl_import_ensembl_table"
) -> Dict[str, str]:
    """
    ETL pipeline for importing Ensembl genomic data.
    
    Downloads Ensembl mapping files from FTP, verifies checksums,
    uploads to object storage, and processes with Spark.
    
    Args:
        ensembl_version: Ensembl release version
        file_types: List of mapping file types to download
        base_url: Ensembl FTP base URL
        bucket_name: S3 bucket name for storage
        s3_prefix: S3 key prefix for files
        s3_endpoint: Custom S3 endpoint URL
        spark_class: Spark application main class
        spark_config: Spark configuration identifier
        table_name: Target table name
        app_name: Spark application name
        
    Returns:
        Dictionary with pipeline execution results
    """
    if file_types is None:
        file_types = ["canonical", "ena", "entrez", "refseq", "uniprot"]
    
    # Create temporary directory for downloads
    download_dir = tempfile.mkdtemp(prefix="ensembl_")
    
    # Step 1: Check for new version
    version_info = check_for_new_version(base_url, ensembl_version)
    print(f"Version check: {version_info}")
    
    # Step 2: Download CHECKSUMS file
    checksums_content = download_ensembl_checksums(base_url)
    
    # Step 3: Download all mapping files in parallel
    download_futures = []
    for file_type in file_types:
        future = download_ensembl_mapping_file.submit(
            base_url=base_url,
            file_type=file_type,
            version=ensembl_version,
            download_dir=download_dir
        )
        download_futures.append(future)
    
    # Wait for all downloads to complete
    wait(download_futures)
    download_results = [future.result() for future in download_futures]
    
    # Step 4: Verify checksums and upload to S3 in parallel
    upload_futures = []
    for result in download_results:
        file_path = result["file_path"]
        file_type = result["file_type"]
        
        # Verify checksum
        verify_md5_checksum(file_path, checksums_content)
        
        # Upload to S3
        s3_key = f"{s3_prefix}/Homo_sapiens.GRCh38.{file_type}.tsv.gz"
        future = upload_to_s3.submit(
            file_path=file_path,
            bucket_name=bucket_name,
            s3_key=s3_key,
            endpoint_url=s3_endpoint
        )
        upload_futures.append((file_type, future))
    
    # Wait for all uploads to complete
    wait([f for _, f in upload_futures])
    s3_uris = {ft: f.result() for ft, f in upload_futures}
    
    # Step 5: Run Spark job to process files and load into table
    input_path = f"s3a://{bucket_name}/{s3_prefix}/"
    spark_result = run_spark_import_job(
        spark_class=spark_class,
        spark_config=spark_config,
        table_name=table_name,
        input_path=input_path,
        app_name=app_name,
        spark_steps="default"
    )
    
    # Cleanup temporary directory
    for file_path in [r["file_path"] for r in download_results]:
        try:
            os.remove(file_path)
        except OSError:
            pass
    try:
        os.rmdir(download_dir)
    except OSError:
        pass
    
    return {
        "status": "completed",
        "version": ensembl_version,
        "files_processed": list(s3_uris.keys()),
        "s3_uris": s3_uris,
        "table": table_name,
        "spark_result": spark_result
    }


# Deployment scheduling note:
# This pipeline has a manual schedule (no automatic scheduling).
# To create a deployment with manual trigger:
# prefect deployment build etl_import_ensembl.py:etl_import_ensembl -n etl-import-ensembl-manual
# prefect deployment apply etl_import_ensembl-deployment.yaml
# Then trigger manually via: prefect deployment run etl_import_ensembl/etl-import-ensembl-manual

if __name__ == '__main__':
    # Local execution entry point
    result = etl_import_ensembl()
    print(f"Pipeline completed: {result}")