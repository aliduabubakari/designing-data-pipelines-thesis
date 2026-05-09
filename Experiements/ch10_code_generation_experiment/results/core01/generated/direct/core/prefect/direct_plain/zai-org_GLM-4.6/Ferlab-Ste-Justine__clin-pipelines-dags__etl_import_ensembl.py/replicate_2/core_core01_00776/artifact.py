import os
import subprocess
import requests
from typing import List, Dict, Any
from pathlib import Path
from prefect import flow, task


@task
def download_ensembl_files(
    base_url: str = "http://ftp.ensembl.org/pub/current_tsv/homo_sapiens",
    types: List[str] = None,
    local_dir: str = "/tmp/ensembl"
) -> Dict[str, str]:
    """Download Ensembl mapping files from FTP and check for new versions."""
    if types is None:
        types = ["canonical", "ena", "entrez", "refseq", "uniprot"]
    
    os.makedirs(local_dir, exist_ok=True)
    
    # Download checksums file first
    checksums_url = f"{base_url}/CHECKSUMS"
    checksums_path = os.path.join(local_dir, "CHECKSUMS")
    
    response = requests.get(checksums_url)
    response.raise_for_status()
    
    with open(checksums_path, "w") as f:
        f.write(response.text)
    
    # Parse checksums to get version
    version = "current"  # Default version, could be parsed from checksums
    
    downloaded_files = {}
    
    # Download each mapping file
    for file_type in types:
        filename = f"Homo_sapiens.GRCh38.{version}.{file_type}.tsv.gz"
        file_url = f"{base_url}/{filename}"
        local_path = os.path.join(local_dir, filename)
        
        response = requests.get(file_url, stream=True)
        response.raise_for_status()
        
        with open(local_path, "wb") as f:
            for chunk in response.iter_content(chunk_size=8192):
                f.write(chunk)
        
        downloaded_files[file_type] = local_path
    
    downloaded_files["checksums"] = checksums_path
    return downloaded_files


@task
def upload_to_object_storage(
    files: Dict[str, str],
    bucket: str = "cqgc-prod-app-datalake",
    prefix: str = "raw/landing/ensembl"
) -> Dict[str, str]:
    """Upload downloaded files to S3-compatible object storage."""
    uploaded_paths = {}
    
    for file_type, local_path in files.items():
        if file_type == "checksums":
            s3_key = f"{prefix}/CHECKSUMS"
        else:
            filename = os.path.basename(local_path)
            s3_key = f"{prefix}/{filename}"
        
        # Use AWS CLI for S3 upload (assumes credentials are configured)
        cmd = ["aws", "s3", "cp", local_path, f"s3://{bucket}/{s3_key}"]
        result = subprocess.run(cmd, capture_output=True, text=True)
        
        if result.returncode != 0:
            raise RuntimeError(f"Failed to upload {local_path}: {result.stderr}")
        
        uploaded_paths[file_type] = f"s3://{bucket}/{s3_key}"
    
    return uploaded_paths


@task
def run_spark_job(
    input_paths: Dict[str, str],
    spark_class: str = "bio.ferlab.datalake.spark3.publictables.ImportPublicTable",
    spark_config: str = "config-etl-large",
    table_name: str = "ensembl_mapping",
    steps: str = "default",
    app_name: str = "etl_import_ensembl_table"
) -> str:
    """Execute Spark job to process Ensembl mapping files."""
    # Prepare input paths for Spark job
    input_files = []
    for file_type, path in input_paths.items():
        if file_type != "checksums":
            input_files.append(path)
    
    # Build spark-submit command
    cmd = [
        "spark-submit",
        "--master", "k8s://https://kubernetes.default.svc",
        "--name", app_name,
        "--conf", f"spark.config={spark_config}",
        "--class", spark_class,
        "spark-app.jar",  # Assuming the JAR is available
        "--input-files", ",".join(input_files),
        "--table-name", table_name,
        "--steps", steps
    ]
    
    # Execute Spark job
    result = subprocess.run(cmd, capture_output=True, text=True)
    
    if result.returncode != 0:
        raise RuntimeError(f"Spark job failed: {result.stderr}")
    
    return f"Successfully loaded data into table: {table_name}"


@flow(name="etl_import_ensembl")
def etl_import_ensembl_flow():
    """ETL pipeline for importing Ensembl genomic data from FTP to object storage and processing with Spark."""
    # Step 1: Download files from FTP
    downloaded_files = download_ensembl_files()
    
    # Step 2: Upload to object storage
    uploaded_paths = upload_to_object_storage(files=downloaded_files)
    
    # Step 3: Process with Spark
    result = run_spark_job(input_paths=uploaded_paths)
    
    return result


if __name__ == "__main__":
    # For manual execution - deployment scheduling should be configured separately
    etl_import_ensembl_flow()