import os
import subprocess
import hashlib
from typing import List, Dict, Tuple
from pathlib import Path

import requests
from prefect import flow, task


@task
def download_ensembl_files(
    base_url: str = "http://ftp.ensembl.org/pub/current_tsv/homo_sapiens",
    file_types: List[str] = None,
) -> Tuple[Dict[str, str], str]:
    """Download Ensembl mapping files and checksums from FTP."""
    if file_types is None:
        file_types = ["canonical", "ena", "entrez", "refseq", "uniprot"]
    
    # Download checksums file
    checksums_url = f"{base_url}/CHECKSUMS"
    checksums_response = requests.get(checksums_url)
    checksums_response.raise_for_status()
    checksums_content = checksums_response.text
    
    # Parse checksums
    checksums = {}
    for line in checksums_content.strip().split('\n'):
        if line.strip():
            parts = line.split()
            if len(parts) >= 2:
                checksums[parts[1]] = parts[0]
    
    # Download files
    downloaded_files = {}
    version = "current"  # Would extract from actual filename in real implementation
    
    for file_type in file_types:
        filename = f"Homo_sapiens.GRCh38.{version}.{file_type}.tsv.gz"
        file_url = f"{base_url}/{filename}"
        
        response = requests.get(file_url, stream=True)
        response.raise_for_status()
        
        local_path = f"/tmp/{filename}"
        with open(local_path, 'wb') as f:
            for chunk in response.iter_content(chunk_size=8192):
                f.write(chunk)
        
        # Verify checksum
        with open(local_path, 'rb') as f:
            file_hash = hashlib.md5(f.read()).hexdigest()
        
        expected_checksum = checksums.get(filename)
        if expected_checksum and file_hash != expected_checksum:
            raise ValueError(f"Checksum mismatch for {filename}")
        
        downloaded_files[file_type] = local_path
    
    return downloaded_files, version


@task
def upload_to_object_storage(
    downloaded_files: Dict[str, str],
    version: str,
    bucket_name: str = "cqgc-prod-app-datalake",
    bucket_prefix: str = "raw/landing/ensembl",
) -> Dict[str, str]:
    """Upload downloaded files to S3-compatible object storage."""
    uploaded_paths = {}
    
    for file_type, local_path in downloaded_files.items():
        filename = os.path.basename(local_path)
        s3_key = f"{bucket_prefix}/{filename}"
        
        # Use AWS CLI for S3 upload (could also use boto3)
        cmd = [
            "aws", "s3", "cp",
            local_path,
            f"s3://{bucket_name}/{s3_key}"
        ]
        
        result = subprocess.run(cmd, capture_output=True, text=True)
        if result.returncode != 0:
            raise RuntimeError(f"Failed to upload {filename}: {result.stderr}")
        
        uploaded_paths[file_type] = f"s3://{bucket_name}/{s3_key}"
        
        # Clean up local file
        os.remove(local_path)
    
    return uploaded_paths


@task
def run_spark_job(
    s3_paths: Dict[str, str],
    spark_class: str = "bio.ferlab.datalake.spark3.publictables.ImportPublicTable",
    spark_config: str = "config-etl-large",
    table_name: str = "ensembl_mapping",
    app_name: str = "etl_import_ensembl_table",
) -> str:
    """Run Spark job to process Ensembl mapping files."""
    # Build Spark submit command
    cmd = [
        "spark-submit",
        "--class", spark_class,
        "--master", "k8s://https://kubernetes.default.svc",
        "--conf", f"spark.app.name={app_name}",
        "--conf", f"spark.config={spark_config}",
        "--conf", f"spark.table.name={table_name}",
    ]
    
    # Add input paths as Spark arguments
    for file_type, s3_path in s3_paths.items():
        cmd.extend(["--conf", f"spark.input.{file_type}={s3_path}"])
    
    # Run Spark job
    result = subprocess.run(cmd, capture_output=True, text=True)
    if result.returncode != 0:
        raise RuntimeError(f"Spark job failed: {result.stderr}")
    
    return f"Successfully loaded data into {table_name} table"


@flow(name="etl_import_ensembl")
def etl_import_ensembl_flow():
    """ETL pipeline for importing Ensembl genomic data from FTP to object storage and processing with Spark."""
    # Step 1: Download files from FTP
    downloaded_files_future = download_ensembl_files.submit()
    
    # Step 2: Upload to object storage (depends on download completion)
    uploaded_paths_future = upload_to_object_storage.submit(
        downloaded_files=downloaded_files_future.result()[0],
        version=downloaded_files_future.result()[1]
    )
    
    # Step 3: Process with Spark (depends on upload completion)
    spark_result = run_spark_job.submit(s3_paths=uploaded_paths_future.result())
    
    return spark_result.result()


if __name__ == "__main__":
    # For manual execution - deployment scheduling would be configured separately
    etl_import_ensembl_flow()